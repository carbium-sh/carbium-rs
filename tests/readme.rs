//! crates.io and GitHub show README code exactly as written, so it holds none of rustdoc's hidden lines.
#[test]
fn readme_code_hides_no_line() {
    let mut rust = false;
    for (n, line) in include_str!("../README.md").lines().enumerate() {
        if let Some(info) = line.strip_prefix("```") {
            rust = !rust && info.starts_with("rust");
        } else if rust {
            let code = line.trim_start();
            assert!(
                code != "#" && !code.starts_with("# "),
                "README.md:{}: {line}",
                n + 1
            );
        }
    }
}
