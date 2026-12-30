/// Puts the variables of the environment into the text of a config file: `${NAME}` is
/// the value of `NAME`. In a string in double quotes, any value is taken as it is. The
/// error is the name of one that is missing, or has no end.
pub(crate) fn fill(text: &str, find: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut filled = String::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("${") {
        let end = after.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(after.len());
        let (name, after) = after.split_at(end);
        let (value, after) = find(name).zip(after.strip_prefix('}')).ok_or(name)?;
        filled += before;
        value.chars().for_each(|c| push(&mut filled, c));
        rest = after;
    }
    Ok(filled + rest)
}

/// Adds a character as it has to be in a string in double quotes.
fn push(text: &mut String, c: char) {
    match c {
        '"' | '\\' => text.extend(['\\', c]),
        c if c.is_control() => *text += &format!("\\u{:04X}", u32::from(c)),
        c => text.push(c),
    }
}

#[cfg(test)]
#[path = "tests/variables.rs"]
mod tests;
