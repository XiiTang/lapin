//! Single-attempt transports for the supplied connector tests.
pub fn once<S: Send, R>(stream: S) -> impl AsyncFn(lapin::uri::AMQPUri, R) -> lapin::Result<S> {
    let stream = std::sync::Mutex::new(Some(stream));
    async move |_, _| Ok(stream.lock().unwrap().take().expect("unexpected redial"))
}
