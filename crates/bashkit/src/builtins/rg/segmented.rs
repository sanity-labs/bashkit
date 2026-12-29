//! Line-local search. Preserve the formatter and matcher used by buffered
//! search, while retaining only a partial record and the bounded result.
use super::*;
use crate::builtins::{InputChunks, segments::Reader};

impl RgSearch<'_> {
    pub(super) fn read_error(&mut self, display: &str, error: Error, budget: &mut RgReadBudget) {
        match error {
            Error::ResourceLimit(_) | Error::Cancelled => budget.failure = Some(error),
            _ => self.error(&format!(
                "rg: {display}: {}\n",
                crate::error::io_error_reason(&error)
            )),
        }
    }

    pub(super) async fn read_view(
        &mut self,
        mut reader: Reader,
        display: String,
        explicit: bool,
        path: Option<(&Path, &Path)>,
        budget: &mut RgReadBudget,
    ) {
        let opts = self.opts;
        reader.work_stride = 64;
        let streaming = reader.text()
            && !opts.multiline
            && !opts.search_zip
            && !opts.stats
            && !opts.json
            && !opts.passthru
            && !self.has_context
            && !opts.only_matching
            && !opts.vimgrep
            && opts.replacement.is_none()
            && opts.preprocessor.is_none()
            && opts.encoding == RgEncoding::Auto;
        if !streaming {
            if let Some((file, cwd)) = path
                && let Err(e) = opts.validate_preprocessor_for(file, cwd)
            {
                self.error(&format!("rg: {display}: {e}\n"));
                return;
            }
            let bytes = match reader.collect().await {
                Ok(bytes) => bytes,
                Err(e) => {
                    self.read_error(&display, e, budget);
                    return;
                }
            };
            let content = match path {
                Some((file, _)) if opts.search_zip && is_gzip_path(file) => {
                    match rg_search_bytes(file, &bytes, opts) {
                        Ok(data) => decode_rg_content(&data, opts),
                        Err(e) => {
                            self.error(&format!("rg: {display}: {e}\n"));
                            return;
                        }
                    }
                }
                Some(_) => decode_rg_content(&bytes, opts),
                None => String::from_utf8_lossy(&bytes).into_owned(),
            };
            // Buffered modes build an index of records. Admit that workspace
            // before splitting a dense file into descriptors.
            if let Some(b) = &budget.budget {
                let records = content
                    .as_bytes()
                    .iter()
                    .filter(|&&c| c == rg_record_terminator(opts) as u8)
                    .count()
                    + 1;
                let workspace =
                    content.len().saturating_add(records.saturating_mul(
                        std::mem::size_of::<RgLine>() + std::mem::size_of::<usize>(),
                    ));
                let _lease = match b.lease_bytes(workspace) {
                    Ok(lease) => lease,
                    Err(e) => {
                        budget.exceeded = Some(e);
                        return;
                    }
                };
                self.push(RgInput {
                    display,
                    content,
                    explicit,
                });
            } else {
                self.push(RgInput {
                    display,
                    content,
                    explicit,
                });
            }
            return;
        }
        let mark = self.output.len();
        let previous = self.any_match;
        let result = self.scan_records(reader, &display, path.is_some()).await;
        let gave_up = self.regex.take_gave_up();
        if result.is_err() || gave_up {
            self.output.truncate(mark);
            self.any_match = previous;
            self.done = None;
            if let Err(e) = result {
                self.read_error(&display, e, budget);
            } else {
                self.error(&format!(
                    "rg: {display}: regex backtracking limit ({}) exceeded\n",
                    crate::builtins::search_common::FANCY_BACKTRACK_LIMIT
                ));
            }
        }
    }

    async fn scan_records(
        &mut self,
        reader: Reader,
        filename: &str,
        strip_bom: bool,
    ) -> Result<()> {
        let opts = self.opts;
        let mut input = InputChunks::file(reader)?;
        let mut index = 0;
        let mut offset = 0;
        let mut matched = 0;
        let mut count = 0;
        let summary = opts.quiet
            || opts.files_with_matches
            || opts.files_without_matches
            || opts.count_only
            || opts.count_matches;
        let term = rg_record_terminator(opts);
        let heading = opts.heading && self.show_filename;
        let output = &mut self.output;
        let limit = self.output_limit;
        'blocks: while opts.max_count != Some(matched) {
            let Some(piece) = input.records(term as u8).await? else {
                break;
            };
            let mut text = std::str::from_utf8(&piece).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid UTF-8 in text handle",
                )
            })?;
            if offset == 0 && strip_bom {
                text = text.strip_prefix('\u{feff}').unwrap_or(text);
            }
            for mut line in iter_rg_lines(text, opts.crlf, opts.null_data) {
                let line_idx = index;
                index += 1;
                line.start_offset += offset;
                if self.regex.is_match(line.match_text) == opts.invert_match {
                    if opts.stop_on_nonmatch && matched > 0 {
                        break 'blocks;
                    }
                    continue;
                }
                matched += 1;
                if !opts.files_without_matches {
                    self.any_match = true;
                }
                if opts.quiet || opts.files_with_matches || opts.files_without_matches {
                    break 'blocks;
                }
                if summary {
                    count += if opts.count_matches && !opts.invert_match {
                        self.regex.count_matches(line.match_text)
                    } else {
                        1
                    };
                } else {
                    if heading && matched == 1 {
                        if !output.is_empty() {
                            output.push(term);
                        }
                        output.push_str(&color_path(
                            filename,
                            opts.color_enabled(),
                            &opts.color_scheme,
                        ));
                        output.push(term);
                    }
                    write_selected_line(
                        output,
                        limit,
                        filename,
                        self.show_filename && !heading,
                        line_idx,
                        line,
                        self.regex,
                        opts,
                    );
                }
                if opts.max_count == Some(matched) {
                    break 'blocks;
                }
            }
            offset += text.len();
        }
        if opts.quiet {
            self.done = rg_quiet_result(opts, matched, &mut self.any_match, &self.stderr);
        } else if opts.files_with_matches || opts.files_without_matches {
            if (matched > 0) == opts.files_with_matches {
                self.any_match = true;
                output.push_str(&color_path(
                    filename,
                    opts.color_enabled(),
                    &opts.color_scheme,
                ));
                output.push(if opts.null { '\0' } else { term });
            }
        } else if summary && (count > 0 || opts.include_zero) {
            if self.show_filename {
                output.push_str(&color_path(
                    filename,
                    opts.color_enabled(),
                    &opts.color_scheme,
                ));
                output.push(if opts.null { '\0' } else { ':' });
            }
            output.push_str(&count.to_string());
            output.push(term);
        }
        truncate_rg_output(output, limit);
        Ok(())
    }
}
