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
    model: String,
    effort: String,
}

impl Peer {
    fn config_options(&self) -> Value {
        let mut efforts = vec![json!({"value":"high","name":"High"})];
        if self.model == "opus-test" {
            efforts.push(json!({"value":"xhigh","name":"Extra High"}));
            efforts.push(json!({"value":"max","name":"Maximum"}));
        }
        json!([
            {"type":"select","id":"engine","name":"Model","category":"model","currentValue":self.model,
             "options":[{"group":"claude","name":"Claude","options":[{"value":"default","name":"Default"},
                       {"value":"opus-test","name":"Opus 5.5"}]}]},
            {"type":"select","id":"budget","name":"Reasoning","category":"thought_level","currentValue":self.effort,"options":efforts},
            {"type":"select","id":"mode","name":"Permissions","currentValue":if self.auto_selected {"auto"} else {"default"},
             "options":[{"value":"default","name":"Manual"},{"value":"bypassPermissions","name":"Bypass"},{"value":"auto","name":"Auto"}]}
        ])
    }

    fn set_config(&mut self, params: &Value) -> Result<Value> {
        match (params["configId"].as_str(), params["value"].as_str()) {
            (Some("engine"), Some("default")) => {
                self.model = "default".into();
                self.effort = "high".into();
            }
            (Some("engine"), Some("opus-test")) => self.model = "opus-test".into(),
            (Some("budget"), Some("xhigh")) if self.model == "opus-test" => {
                self.effort = "xhigh".into()
            }
            // Simulate a harness that silently substitutes its default.
            (Some("budget"), Some("max")) => self.effort = "high".into(),
            (Some("mode"), Some("auto")) => self.auto_selected = true,
            _ => anyhow::bail!("unexpected selection {params}"),
        }
        Ok(json!({"configOptions":self.config_options()}))
    }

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
            "check selection" => {
                ensure!(self.auto_selected, "expected Auto before first turn");
                ensure!(
                    self.model == "opus-test" && self.effort == "xhigh",
                    "incorrect selection"
                );
            }
            "update selection" => {
                self.model = "opus-test".into();
                self.effort = "xhigh".into();
                self.update(json!({"sessionUpdate":"config_option_update","configOptions":self.config_options()})).await?;
                // A nested harness session shares this connection but owns its own settings.
                self.emit(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"nested","update":{
                    "sessionUpdate":"config_option_update","configOptions":[]}}})).await?;
            }
            "cancel" => return self.await_cancellation().await,
            "hold slot" => {
                while let Some(line) = self.input.next_line().await? {
                    let frame: Value = serde_json::from_str(&line)?;
                    if frame["method"] == "session/cancel" {
                        return Ok(json!({"stopReason":"cancelled"}));
                    }
                }
                anyhow::bail!("session closed")
            }
            "pool progress" => {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                self.update(
                    json!({"sessionUpdate":"tool_call","toolCallId":"build","title":"Compiling"}),
                )
                .await?;
                tokio::time::sleep(std::time::Duration::from_millis(350)).await;
            }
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
                    json!({"protocolVersion":1,"agentCapabilities":if self.claude {
                        json!({"sessionCapabilities":{"options":{}}})
                    } else { json!({}) }})
                }
                Some("session/new") => {
                    self.worker_server = frame["params"]["mcpServers"][0].clone();
                    if self.claude {
                        json!({"sessionId":SESSION, "configOptions":self.config_options()})
                    } else {
                        json!({"sessionId":SESSION})
                    }
                }
                Some("session/options") if self.claude => {
                    ensure!(
                        std::path::Path::new(
                            frame["params"]["cwd"].as_str().context("missing cwd")?
                        )
                        .is_absolute()
                    );
                    json!({"configOptions":self.config_options()})
                }
                Some("session/set_config_option") if self.claude => {
                    self.set_config(&frame["params"])?
                }
                Some("session/set_config_option") if frame["params"]["value"] == "legacy-test" => {
                    json!({})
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
        model: "default".into(),
        effort: "high".into(),
    }
    .run()
    .await
}
