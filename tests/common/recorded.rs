//! The answers recorded in `vectors/stored_bytes.txt`, a section a test.

/// The answers of a test are the ones recorded under its name.
///
/// `UPDATE_STORED_BYTES=<folder>` writes those of the version under test there.
pub fn recorded(test: &str, answers: &str) {
    if let Ok(folder) = std::env::var("UPDATE_STORED_BYTES") {
        let file = std::path::Path::new(&folder).join(format!("{test}.txt"));
        std::fs::write(file, format!("## {test}\n{}\n", answers.trim_end())).unwrap();
        return;
    }
    let all = include_str!("../vectors/stored_bytes.txt");
    let mut sections = all.split("## ").skip(1);
    let section = sections.find_map(|section| section.strip_prefix(&format!("{test}\n")));
    let section = section.unwrap_or_default().trim_end();
    assert_eq!(answers.trim_end(), section, "{test}");
}
