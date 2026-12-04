use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

pub struct McpClient {
    pub child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    sequence: u32,
}

impl McpClient {
    pub fn spawn(mut command: Command) -> Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let input = child.stdin.take().context("missing client stdin")?;
        let output = BufReader::new(child.stdout.take().context("missing client stdout")?).lines();
        Ok(Self {
            child,
            input,
            output,
            sequence: 0,
        })
    }

    pub async fn request(&mut self, method: &str, mut params: Value) -> Result<Value> {
        params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{}});
        self.request_with_params(method, params).await
    }

    pub async fn notify(&mut self, method: &str, params: Value) -> Result<()> {
        self.send(json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await
    }

    async fn send(&mut self, frame: Value) -> Result<()> {
        self.input
            .write_all(format!("{frame}\n").as_bytes())
            .await?;
        Ok(())
    }

    pub async fn request_with_params(&mut self, method: &str, params: Value) -> Result<Value> {
        self.sequence += 1;
        self.send(json!({"jsonrpc":"2.0","id":self.sequence,"method":method,"params":params}))
            .await?;
        let line =
            tokio::time::timeout(std::time::Duration::from_secs(30), self.output.next_line())
                .await
                .with_context(|| format!("timed out waiting for {method}"))??
                .context("stdio closed")?;
        let response: Value = serde_json::from_str(&line)?;
        ensure!(
            response["id"] == self.sequence && response["error"].is_null(),
            "{method} returned {response}"
        );
        Ok(response["result"].clone())
    }

    pub async fn call(&mut self, name: &str, arguments: Value) -> Result<Value> {
        let result = self
            .request("tools/call", json!({"name":name,"arguments":arguments}))
            .await?;
        ensure!(result["isError"] != true, "{name} returned {result}");
        serde_json::from_str(
            result["content"][0]["text"]
                .as_str()
                .context("missing tool content")?,
        )
        .with_context(|| format!("invalid {name} result: {result}"))
    }
}
