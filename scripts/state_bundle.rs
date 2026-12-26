use std::{env, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let destination = PathBuf::from(env::args_os().nth(1).ok_or("missing output directory")?);
    let build = gesta_state_cloudflare::build_state_worker()?;
    fs::create_dir(&destination)?;
    for module in &build.bundle.modules {
        fs::copy(build.directory().join(&module.name), destination.join(&module.name))?;
    }
    Ok(())
}
