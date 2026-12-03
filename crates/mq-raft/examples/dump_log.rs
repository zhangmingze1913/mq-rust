fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: dump_log <raft.log>")?;
    let lines = mq_raft::inspect_log(path)?;
    for line in &lines {
        println!("{line}");
    }
    eprintln!("records={}", lines.len());
    Ok(())
}
