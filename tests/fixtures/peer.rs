use super::wire::McpClient;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Stdin, Stdout};
use tokio::process::Command;

const SESSION: &str = "fixture-session";

struct Peer {
    input: tokio::io::Lines<BufReader<Stdin>>,
    output: Stdout,
    worker_server: Value,
    turns: usize,
    claude: bool,
    auto_selected: bool,
}

impl Peer {
    async fn emit(&mut self, frame: Value) -> Result<()> {
        self.output
            .write_all(format!("{frame}\n").as_bytes())
            .await?;
        self.output.flush().await?;
        Ok(())
    }

    async fn update(&mut self, update: Value) -> Result<()> {
        self.emit(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":SESSION,"update":update}})).await
    }

    async fn client_request(&mut self, id: &str, params: Value) -> Result<Value> {
        self.emit(
            json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission","params":params}),
        )
        .await?;
        let reply: Value = serde_json::from_str(
            &self
                .input
                .next_line()
                .await?
                .context("client disconnected")?,
        )?;
        ensure!(reply["id"] == id, "unexpected response {reply}");
        Ok(reply)
    }

    async fn permission(&mut self, command: &str) -> Result<()> {
        let reply = self.client_request(command, json!({"sessionId":SESSION,
            "toolCall":{"toolCallId":"build","title":"Run command","kind":"execute","rawInput":{"command":command}},
            "options":[{"optionId":"always","name":"Always allow","kind":"allow_always"},
                       {"optionId":"once","name":"Allow once","kind":"allow_once"}]})).await?;
        ensure!(
            reply["result"]["outcome"]["optionId"]
                == if command == "cargo test" {
                    "always"
                } else {
                    "once"
                },
            "unexpected permission response: {reply}"
        );
        Ok(())
    }

    async fn await_cancellation(&mut self) -> Result<Value> {
        self.emit(json!({"jsonrpc":"2.0", "id":"pending", "method":"session/request_permission",
            "params":{"sessionId":SESSION,"toolCall":{"toolCallId":"pending","kind":"execute","rawInput":{"command":"cargo check"}},
            "options":[{"optionId":"once","name":"Allow once","kind":"allow_once"}]}})).await?;
        let mut cancel = false;
        let mut replied = false;
        while !(cancel && replied) {
            let frame: Value = serde_json::from_str(
                &self
                    .input
                    .next_line()
                    .await?
                    .context("missing cancellation")?,
            )?;
            cancel |= frame["method"] == "session/cancel";
            replied |=
                frame["id"] == "pending" && frame["result"]["outcome"]["outcome"] == "cancelled";
        }
        Ok(json!({"stopReason":"cancelled"}))
    }

    async fn question(&self) -> Result<()> {
        let server = &self.worker_server;
        let mut cmd = Command::new(server["command"].as_str().context("missing worker shim")?);
        cmd.arg("worker-stdio");
        for var in server["env"]
            .as_array()
            .context("missing loopback environment")?
        {
            cmd.env(
                var["name"].as_str().context("env name")?,
                var["value"].as_str().context("env value")?,
            );
        }
        let mut client = McpClient::spawn(cmd)?;
        let result = client
            .request(
                "tools/call",
                json!({"name":"ask_coordinator","arguments":{"question":"Which format?"}}),
            )
            .await?;
        ensure!(
            result["content"][0]["text"] == "JSON",
            "unexpected coordinator answer {result}"
        );
        let answer = client.request("tools/call", json!({
            "name":"ask_coordinator",
            "arguments":{"question":"Which check?", "choices":["Unit","Integration","Both"], "context":"Choose test coverage."}
        })).await?;
        ensure!(
            answer["content"][0]["text"] == "Both",
            "unexpected choice {answer}"
        );
        client
            .call(
                "submit_structured_output",
                json!({
                    "summary":"Checked working files","verdict":"approved","findings":[],
                    "metadata":{"checks":[true,3,{"label":"local"}]}
                }),
            )
            .await?;
        Ok(())
    }

    async fn turn(&mut self, prompt: &str) -> Result<Value> {
        self.turns += 1;
        match prompt {
            "build" => {
                let invalid = self.client_request("malformed", json!({})).await?;
                ensure!(invalid["error"]["code"] == -32602);
                self.update(json!({"sessionUpdate":"tool_call","toolCallId":"build","title":"Starting build"})).await?;
                self.update(json!({"sessionUpdate":"tool_call_update","toolCallId":"build","title":"Checking build"})).await?;
                let mut stderr = tokio::io::stderr();
                stderr.write_all(&vec![b'x'; 300 * 1024]).await?;
                stderr.write_all(b"end of noisy stderr\n").await?;
                stderr.flush().await?;
                self.permission("cargo test").await?;
                self.permission("git push").await?;
                self.update(json!({"sessionUpdate":"tool_call_update","toolCallId":"build","status":"completed"})).await?;
                self.question().await?;
            }
            "check mode" => ensure!(self.auto_selected, "expected Auto before first turn"),
            "cancel" => return self.await_cancellation().await,
            "progress" => {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                self.update(json!({"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"Making progress"}})).await?;
                tokio::time::sleep(std::time::Duration::from_millis(750)).await;
            }
            "descendant" => {
                let _child = Command::new(std::env::current_exe()?)
                    .arg("--hold-lock")
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()?;
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while !std::path::Path::new("descendant.ready").exists() {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await?;
            }
            "fail" => {
                eprintln!("fixture turn failed");
                anyhow::bail!("fixture requested failure")
            }
            _ => {}
        }
        self.update(json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":format!("finished turn {}",self.turns)}})).await?;
        Ok(json!({"stopReason":"end_turn"}))
    }

    async fn run(&mut self) -> Result<()> {
        while let Some(line) = self.input.next_line().await? {
            let frame: Value = serde_json::from_str(&line)?;
            let id = &frame["id"];
            let result = match frame["method"].as_str() {
                Some("initialize") => {
                    ensure!(std::env::var_os("ACPEE_FIXTURE_SECRET").is_none());
                    ensure!(frame["params"]["clientCapabilities"]["terminal"] == false);
                    eprintln!("fixture initialized");
                    json!({"protocolVersion":1,"agentCapabilities":{}})
                }
                Some("session/new") => {
                    self.worker_server = frame["params"]["mcpServers"][0].clone();
                    if self.claude {
                        json!({"sessionId":SESSION, "configOptions":[{"type":"select","id":"mode","name":"Permissions",
                            "currentValue":"default", "options":[{"value":"default","name":"Manual"},
                            {"value":"bypassPermissions", "name":"Bypass"}, {"value":"auto","name":"Auto"}]}]})
                    } else {
                        json!({"sessionId":SESSION})
                    }
                }
                Some("session/set_config_option") if self.claude => {
                    ensure!(
                        frame["params"]["configId"] == "mode" && frame["params"]["value"] == "auto"
                    );
                    self.auto_selected = true;
                    json!({"configOptions":[]})
                }
                Some("session/set_config_option") => {
                    self.emit(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"unsupported fixture model"}})).await?;
                    continue;
                }
                Some("session/prompt") => {
                    self.turn(
                        frame["params"]["prompt"][0]["text"]
                            .as_str()
                            .context("missing prompt")?,
                    )
                    .await?
                }
                _ => continue,
            };
            self.emit(json!({"jsonrpc":"2.0","id":id,"result":result}))
                .await?;
        }
        Ok(())
    }
}

pub async fn run(claude: bool) -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--hold-lock") {
        let file = std::fs::File::create("descendant.lock")?;
        file.lock()?;
        std::fs::write("descendant.ready", [])?;
        // A failed assertion in the parent must still leave a bounded lifetime.
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        return Ok(());
    }
    if !claude {
        ensure!(
            std::env::args().skip(1).eq([
                "--no-auto-update",
                "--permission-mode",
                "auto",
                "agent",
                "stdio"
            ]),
            "incorrect Grok profile arguments"
        );
    }
    Peer {
        input: BufReader::new(tokio::io::stdin()).lines(),
        output: tokio::io::stdout(),
        worker_server: Value::Null,
        turns: 0,
        claude,
        auto_selected: false,
    }
    .run()
    .await
}
