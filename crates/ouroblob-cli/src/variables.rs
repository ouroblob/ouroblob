/// Puts values from elsewhere into the text of a config file: `${NAME}` is that of the
/// variable `NAME` of the environment, and `${file:/path}` what is in that file. In a string
/// in double quotes, any value is taken as it is. Comments stay as they are.
///
/// The error is what stands between the brackets when `find` doesn't know it, or when it has no
/// end.
pub(crate) async fn fill(text: &str, find: impl AsyncFn(&str) -> Option<String>) -> Result<String, String> {
    let mut filled = String::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("${") {
        filled += before;
        let line = filled.rsplit('\n').next().unwrap_or_default();
        if line.trim_start().starts_with('#') {
            filled += "${";
            rest = after;
            continue;
        }
        let is_file = after.starts_with("file:");
        let is_end = |c: char| {
            if is_file { c == '}' || c.is_control() } else { !c.is_ascii_alphanumeric() && c != '_' }
        };
        let (name, after) = after.split_at(after.find(is_end).unwrap_or(after.len()));
        let after = after.strip_prefix('}').ok_or(name)?;
        let value = find(name).await.ok_or(name)?;
        // As it has to be in a string in double quotes
        for c in value.chars() {
            match c {
                '"' | '\\' => filled.extend(['\\', c]),
                c if c.is_control() => filled += &format!("\\u{:04X}", u32::from(c)),
                c => filled.push(c),
            }
        }
        rest = after;
    }
    Ok(filled + rest)
}

#[cfg(test)]
#[path = "tests/variables.rs"]
mod tests;
