use gesta_iac::{
    identity::OperationId,
    registry::intent::{Intent, Request},
};
use std::{fs, path::PathBuf};

pub struct Directory(pub PathBuf);

impl Directory {
    pub fn new() -> Self {
        let unique = OperationId::candidate().unwrap();
        let path = std::env::temp_dir().join(format!("registry-{unique}"));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    pub fn prepare(&self, name: &str, request: Request) -> Intent {
        Intent::prepare(self.0.join(name), request).unwrap()
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
