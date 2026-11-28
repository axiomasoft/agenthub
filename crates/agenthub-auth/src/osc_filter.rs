//! Stateful ECMA-48 string filter. An unfinished control string stays
//! suppressed across reads, without buffering its payload.
#[derive(Default)]
pub struct OscSanitizer {
    state: State,
    pending_utf8: Vec<u8>,
}
#[derive(Default, PartialEq, Eq)]
enum State {
    #[default]
    Text,
    Escape,
    String,
    StringEscape,
}

impl OscSanitizer {
    pub fn filter(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for &b in bytes {
            if !self.pending_utf8.is_empty() {
                if b & 0xc0 == 0x80 {
                    self.pending_utf8.push(b);
                    match std::str::from_utf8(&self.pending_utf8) {
                        Ok(s) => {
                            let c = s.chars().next().map(u32::from);
                            if let Some(control) = c.filter(|c| (0x80..=0x9f).contains(c)) {
                                self.control(control as u8, &mut out);
                            } else if self.state == State::Text {
                                out.extend_from_slice(&self.pending_utf8);
                            }
                            self.pending_utf8.clear();
                        }
                        Err(e) if e.error_len().is_some() => self.pending_utf8.clear(),
                        Err(_) => (),
                    }
                    continue;
                }
                self.pending_utf8.clear();
            }
            if (0xc2..=0xf4).contains(&b) {
                if self.state == State::Escape {
                    self.state = State::Text;
                }
                if self.state == State::StringEscape {
                    self.state = State::String;
                }
                self.pending_utf8.push(b);
            } else {
                self.control(b, &mut out);
            }
        }
        out
    }
    fn control(&mut self, b: u8, out: &mut Vec<u8>) {
        use State::*;
        self.state = match (&self.state, b) {
            (String | StringEscape, 7 | 0x9c) | (StringEscape, b'\\') => Text,
            (String | StringEscape, 0x1b) => StringEscape,
            (String | StringEscape, _)
            | (_, 0x90 | 0x98 | 0x9d..=0x9f)
            | (Escape, b']' | b'P' | b'_' | b'^' | b'X') => String,
            (_, 0x1b) => Escape,
            (_, 0x9b) => {
                out.extend_from_slice(b"\x1b[");
                Text
            }
            (_, 0x80..=0x9f) => Text,
            // A terminal ignores most C0 bytes in an escape sequence. Do
            // not emit a dangling ESC which it could combine across chunks.
            (Escape, 0x00..=0x1a | 0x1c..=0x1f | 0x7f) => Escape,
            (Escape, b'[' | b'7' | b'8' | b'D' | b'E' | b'M' | b'c' | b'=' | b'>') => {
                out.extend_from_slice(&[0x1b, b]);
                Text
            }
            (Escape, _) => Text,
            (Text, _) => {
                out.push(b);
                Text
            }
        };
    }
}
