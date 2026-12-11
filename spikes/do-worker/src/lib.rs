//! Spike user crate: expands `export_host!` from a dependency (S0.1) and routes
//! `/obj/{name}/{route}` to the object named `{name}`.
use worker::*;

spike_host::export_host!(class = SpikeObject);

#[event(fetch)]
async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    let segments: Vec<String> =
        url.path().trim_start_matches('/').splitn(3, '/').map(str::to_string).collect();
    let (name, route) = match segments.as_slice() {
        [obj, name, rest @ ..] if obj == "obj" => (name.clone(), rest.first().cloned().unwrap_or_default()),
        _ => return Response::error("usage: /obj/{name}/{route}", 404),
    };
    let target = match url.query() {
        Some(q) => format!("https://object/{route}?{q}"),
        None => format!("https://object/{route}"),
    };
    let method = req.method();
    let body = req.text().await?;
    let headers = Headers::new();
    headers.set(spike_host::NAME_HEADER, &name)?;
    headers.set("content-type", "application/json")?;
    let mut init = RequestInit::new();
    init.with_method(method).with_headers(headers);
    if !body.is_empty() {
        init.with_body(Some(body.into()));
    }
    let stub = env.durable_object(spike_host::BINDING)?.get_by_name(&name)?;
    stub.fetch_with_request(Request::new_with_init(&target, &init)?).await
}
