use std::fmt::Display;
use std::fmt::Write;

/// What each document starts with.
pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

/// A document in XML, as it is written.
#[derive(Debug)]
pub(crate) struct Xml(String);

impl Xml {
    /// Writes a document whose elements are those of S3.
    pub(crate) fn document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self::start();
        let tag = format!("{root} xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"");
        xml.nest(&tag, root, fill);
        xml.0
    }

    /// Writes a document with only text.
    pub(crate) fn text_document(root: &str, text: &str) -> String {
        Self::document(root, |xml| xml.escape(text))
    }

    /// Writes a document without a namespace, as errors are.
    pub(crate) fn plain_document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self::start();
        xml.element(root, fill);
        xml.0
    }

    fn start() -> Self {
        Self(DECLARATION.to_owned())
    }

    /// Writes an element with others in it.
    pub(crate) fn element(&mut self, name: &str, fill: impl FnOnce(&mut Self)) {
        self.nest(name, name, fill);
    }

    fn nest(&mut self, start: &str, name: &str, fill: impl FnOnce(&mut Self)) {
        self.0 += &format!("<{start}>");
        fill(self);
        self.0 += &format!("</{name}>");
    }

    /// Writes an element with text in it.
    pub(crate) fn text(&mut self, name: &str, text: impl Display) {
        self.element(name, |xml| xml.escape(text));
    }

    /// Writes an element with others in it, and with attributes in its start.
    pub(crate) fn element_with(&mut self, name: &str, attributes: &str, fill: impl FnOnce(&mut Self)) {
        self.nest(&format!("{name} {attributes}"), name, fill);
    }

    fn escape(&mut self, text: impl Display) {
        write!(Escaped(&mut self.0), "{text}").expect("a string takes everything");
    }
}

/// Escapes what is special in XML, and the control characters. Most of those are not
/// allowed even then, but S3 writes them like this too.
struct Escaped<'a>(&'a mut String);

impl Write for Escaped<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        for character in text.chars() {
            match character {
                '&' => self.0.push_str("&amp;"),
                '<' => self.0.push_str("&lt;"),
                '>' => self.0.push_str("&gt;"),
                '"' => self.0.push_str("&quot;"),
                '\0'..' ' | '\x7f' => write!(self.0, "&#x{:x};", u32::from(character))?,
                _ => self.0.push(character),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/xml.rs"]
mod tests;
