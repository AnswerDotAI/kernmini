use async_trait::async_trait;
use kernmini::{
    ConnectionFile, ExecuteOutcome, ExecuteRequest, ExecutionContext, KernelInfo, KernelInterrupter, LanguageError, LanguageEvent, LanguageSession, Message,
    Result, Session, run_kernel_with_interrupter,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time;
use zmtpmini::{Dealer, Sub};

#[derive(Clone)]
struct StdinLanguage {
    kernel_ctx: Arc<Mutex<Option<ExecutionContext>>>, debug_gate: watch::Receiver<bool>, env_gate: watch::Receiver<bool>, entered: watch::Sender<usize>,
    debug_active: Arc<AtomicUsize>, env_active: Arc<AtomicUsize>, env_log: Arc<Mutex<Vec<Option<String>>>>, exec_active: Arc<AtomicBool>,
    shutdown_raced: Arc<AtomicBool>
}

impl StdinLanguage {
    fn new(debug_gate: watch::Receiver<bool>, env_gate: watch::Receiver<bool>) -> Self {
        Self { kernel_ctx: Arc::default(), debug_gate, env_gate, entered: watch::channel(0).0, debug_active: Arc::default(), env_active: Arc::default(),
            env_log: Arc::default(), exec_active: Arc::default(), shutdown_raced: Arc::default() }
    }

    async fn wait_serial(&self, active: &AtomicUsize, gate: &watch::Receiver<bool>) {
        assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0, "serialized requests overlapped");
        self.entered.send_modify(|n| *n += 1);
        let _ = gate.clone().wait_for(|&open| open).await;
        active.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl LanguageSession for StdinLanguage {
    async fn kernel_info(&self) -> Result<KernelInfo> {
        self.entered.send_modify(|n| *n += 1);
        let _ = self.debug_gate.clone().wait_for(|&open| open).await;
        Ok(KernelInfo { implementation: "stdin-test".into(), implementation_version: "0.1".into(), supported_features: vec![], banner: String::new(),
            language_info: json!({"name": "test"}), debugger: false })
    }

    async fn set_kernel_context(&self, context: ExecutionContext) -> Result<()> { *self.kernel_ctx.lock().unwrap() = Some(context); Ok(()) }

    async fn execute(&self, request: ExecuteRequest, context: ExecutionContext) -> Result<ExecuteOutcome> {
        if request.code == "after_shutdown" { self.shutdown_raced.store(true, Ordering::SeqCst); return Ok(ExecuteOutcome::default()); }
        let wait_unwind = request.code == "block2";
        self.exec_active.store(true, Ordering::SeqCst);
        let res = tokio::task::spawn_blocking(move || context.input(request.code, false)).await.unwrap();
        if wait_unwind { let _ = self.env_gate.clone().wait_for(|&open| open).await; }
        self.exec_active.store(false, Ordering::SeqCst);
        Ok(match res {
            Ok(value) => ExecuteOutcome { result: Some(json!({"text/plain": value})), ..Default::default() }, Err(err) => ExecuteOutcome {
                error: Some(LanguageError { ename: format!("{:?}", err.kind()), evalue: err.to_string(), traceback: vec![] }), ..Default::default() }
        })
    }

    async fn set_env(&self, env: HashMap<String, Option<String>>) -> Result<()> {
        self.wait_serial(&self.env_active, &self.env_gate).await;
        self.env_log.lock().unwrap().push(env.get("A").cloned().flatten());
        Ok(())
    }

    async fn debug(&self, request: Value) -> Result<Value> {
        self.wait_serial(&self.debug_active, &self.debug_gate).await;
        Ok(json!({"response": {"type": "response", "request_seq": request["seq"], "command": request["command"], "success": true}, "events": []}))
    }

    async fn shutdown(&self) -> Result<()> { if self.exec_active.load(Ordering::SeqCst) { self.shutdown_raced.store(true, Ordering::SeqCst); } Ok(()) }
}

async fn connect_retry(addr: SocketAddr, id: &[u8]) -> Dealer<tokio::net::TcpStream> {
    let deadline = time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(d) = Dealer::connect(addr, Some(id)).await { return d; }
        assert!(time::Instant::now() < deadline, "timed out connecting to {addr}");
        time::sleep(Duration::from_millis(20)).await;
    }
}

async fn send(session: &Session, sock: &mut Dealer<tokio::net::TcpStream>, msg_type: &str, content: Value) -> Result<String> {
    let msg = session.message(msg_type, content, None);
    let id = msg.msg_id().to_owned();
    sock.send(session.encode(&msg)?).await?;
    Ok(id)
}

async fn recv(session: &Session, sock: &mut Dealer<tokio::net::TcpStream>) -> Result<Message> {
    Ok(session.decode(time::timeout(Duration::from_secs(2), sock.recv()).await.unwrap()?)?)
}

#[tokio::test]
async fn stdin_input_interrupt_disconnect_and_reply() -> Result<()> {
    let conn = ConnectionFile::create_local("kernmini-stdin")?;
    let info = conn.info();

    let interrupter = KernelInterrupter::default();
    let ((debug_tx, debug_rx), (env_tx, env_rx)) = (watch::channel(false), watch::channel(false));
    let lang = StdinLanguage::new(debug_rx, env_rx);
    let (kernel_ctx, mut entered, env_log, shutdown_raced) =
        (lang.kernel_ctx.clone(), lang.entered.subscribe(), lang.env_log.clone(), lang.shutdown_raced.clone());
    let kernel_path = conn.path().to_path_buf();
    let kernel_interrupt = interrupter.clone();
    let kernel = tokio::spawn(async move { run_kernel_with_interrupter(&kernel_path, lang, kernel_interrupt).await });

    let session = Session::new(info.key.as_bytes(), "client");
    let addr = |port| -> SocketAddr { info.address(port).unwrap().parse().unwrap() };
    let (shell_addr, iopub_addr, stdin_addr, control_addr) = (addr(info.shell_port), addr(info.iopub_port), addr(info.stdin_port), addr(info.control_port));

    // Missing stdin peer: interrupting unblocks input() with Interrupted and aborts queued executes.
    let mut missing_shell = connect_retry(shell_addr, b"missing").await;
    let req_id = send(&session, &mut missing_shell, "execute_request", json!({"code": "prompt", "allow_stdin": true})).await?;
    time::sleep(Duration::from_millis(50)).await;
    send(&session, &mut missing_shell, "execute_request", json!({"code": "queued", "allow_stdin": true})).await?;
    time::sleep(Duration::from_millis(20)).await;
    interrupter.interrupt();
    let (r1, r2) = (recv(&session, &mut missing_shell).await?, recv(&session, &mut missing_shell).await?);
    let (active_reply, queued_reply) = if r1.parent_id() == Some(req_id.as_str()) { (r1, r2) } else { (r2, r1) };
    assert_eq!((&active_reply.content["ename"], &queued_reply.content["status"]), (&json!("Interrupted"), &json!("aborted")));

    // Debug events emitted through the kernel context arrive on IOPub in FIFO order.
    let mut iopub = Sub::connect(iopub_addr).await?;
    iopub.subscribe(b"").await?;
    assert_eq!(session.decode(time::timeout(Duration::from_secs(2), iopub.recv()).await.unwrap()?)?.msg_type(), "iopub_welcome");
    let ctx = kernel_ctx.lock().unwrap().clone().expect("kernel context registered");
    for i in 0..16 {
        ctx.emit(LanguageEvent::Message { msg_type: "debug_event".into(), content: json!({"seq": i}), metadata: json!({}), identity: None, buffers: vec![] })
            .await?;
    }
    let mut got = Vec::new();
    while got.len() < 16 {
        let msg = session.decode(time::timeout(Duration::from_secs(2), iopub.recv()).await.unwrap()?)?;
        if msg.msg_type() == "debug_event" { got.push(msg.content["seq"].as_u64().unwrap()); }
    }
    assert_eq!(got, (0..16).collect::<Vec<_>>());

    // Connected stdin peer: interrupt, disconnect, and reply scenarios.
    for scenario in ["interrupt", "disconnect", "reply"] {
        let mut shell = connect_retry(shell_addr, scenario.as_bytes()).await;
        let mut stdin = connect_retry(stdin_addr, scenario.as_bytes()).await;
        send(&session, &mut shell, "execute_request", json!({"code": "prompt", "allow_stdin": true})).await?;
        let prompt = recv(&session, &mut stdin).await?;
        assert_eq!(prompt.msg_type(), "input_request");
        match scenario {
            "interrupt" => interrupter.interrupt(), "disconnect" => drop(stdin),
            _ => stdin.send(session.encode(&session.message("input_reply", json!({"value": "ok"}), Some(&prompt)))?).await?
        }
        let reply = recv(&session, &mut shell).await?;
        assert_eq!(reply.msg_type(), "execute_reply");
        match scenario {
            "interrupt" => assert_eq!(reply.content["ename"], "Interrupted"), "disconnect" => assert_eq!(reply.content["ename"], "Closed"),
            _ => assert_eq!(reply.content["status"], "ok")
        }
    }

    // Blocked kernel_info, debug and set_env (each FIFO serialized on independent queues) do not block interrupt; shell shutdown stops routing and drains cleanly.
    let (mut shell, mut stdin, mut control) =
        (connect_retry(shell_addr, b"c").await, connect_retry(stdin_addr, b"c").await, connect_retry(control_addr, b"c").await);
    send(&session, &mut shell, "execute_request", json!({"code": "block", "allow_stdin": true})).await?;
    assert_eq!(recv(&session, &mut stdin).await?.msg_type(), "input_request");
    send(&session, &mut shell, "kernel_info_request", json!({})).await?;
    for seq in [1, 2] { send(&session, &mut control, "debug_request", json!({"type": "request", "seq": seq, "command": "inspect"})).await?; }
    for val in [json!("1"), Value::Null] { send(&session, &mut control, "set_env_request", json!({"env": {"A": val}})).await?; }
    time::timeout(Duration::from_secs(2), entered.wait_for(|&n| n >= 3)).await.unwrap().unwrap();
    send(&session, &mut control, "interrupt_request", json!({})).await?;
    assert_eq!(recv(&session, &mut control).await?.msg_type(), "interrupt_reply");
    assert_eq!(recv(&session, &mut shell).await?.content["ename"], "Interrupted");
    let _ = env_tx.send(true);
    for _ in 0..2 {
        let reply = recv(&session, &mut control).await?;
        assert_eq!((reply.msg_type(), reply.content["status"].as_str()), ("set_env_reply", Some("ok")));
    }
    assert_eq!(*env_log.lock().unwrap(), [Some("1".into()), None]);
    let _ = debug_tx.send(true);
    let info_reply = recv(&session, &mut shell).await?;
    assert_eq!(
        (info_reply.msg_type(), info_reply.content["status"].as_str(), info_reply.content["debugger"].as_bool()), ("kernel_info_reply", Some("ok"), Some(false))
    );
    let debug_seqs = [recv(&session, &mut control).await?, recv(&session, &mut control).await?].map(|m| {
        assert_eq!(m.msg_type(), "debug_reply");
        m.content["request_seq"].as_u64().unwrap()
    });
    assert_eq!(debug_seqs, [1, 2]);

    let _ = env_tx.send(false);
    send(&session, &mut shell, "execute_request", json!({"code": "block2", "allow_stdin": true})).await?;
    assert_eq!(recv(&session, &mut stdin).await?.msg_type(), "input_request");
    send(&session, &mut shell, "shutdown_request", json!({"restart": false})).await?;
    assert_eq!(recv(&session, &mut shell).await?.msg_type(), "shutdown_reply");
    send(&session, &mut shell, "execute_request", json!({"code": "after_shutdown", "allow_stdin": true})).await?;
    let _ = env_tx.send(true);
    assert_eq!(recv(&session, &mut shell).await?.content["ename"], "Interrupted");
    time::timeout(Duration::from_secs(5), kernel).await.unwrap().unwrap()?;
    assert!(!shutdown_raced.load(Ordering::SeqCst));
    Ok(())
}
