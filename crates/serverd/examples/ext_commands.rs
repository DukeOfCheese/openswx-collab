//! A program for the tests of `run_with`: the open-source server plus one command of an edition,
//! `hello`, or one named by `OSWX_TEST_COMMAND` (to try a name a built-in command has).

use std::process::ExitCode;
use std::sync::Arc;

use oswx_server::ext::NoExtensions;
use oswx_serverd::{CommandEnv, CommandFuture, ExtCommand, run_with};

async fn hello(env: CommandEnv, matches: clap::ArgMatches) -> anyhow::Result<String> {
    let who = matches
        .get_one::<String>("who")
        .cloned()
        .unwrap_or_else(|| "world".to_owned());
    // (The environment is what the program was given.)
    let db = env.open().await?;
    db.close().await;
    Ok(format!("hello, {who}"))
}

fn main() -> ExitCode {
    let name = std::env::var("OSWX_TEST_COMMAND").unwrap_or_else(|_| "hello".to_owned());
    // (clap's names are static: this program runs once, so leaking one is fine.)
    let name: &'static str = Box::leak(name.into_boxed_str());
    let command = clap::Command::new(name)
        .about("says hello")
        .arg(clap::Arg::new("who").required(false));
    let hello = ExtCommand {
        command,
        run: Arc::new(|env, matches| -> CommandFuture { Box::pin(hello(env, matches)) }),
    };
    run_with(Arc::new(NoExtensions), vec![hello])
}
