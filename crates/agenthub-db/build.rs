fn main() {
    // sqlx::migrate! tracks individual files, but adding a migration also changes the directory.
    println!("cargo:rerun-if-changed=../../migrations");
}
