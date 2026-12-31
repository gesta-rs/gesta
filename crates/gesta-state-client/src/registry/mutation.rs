use super::{Error, RegistryClient};
use gesta_iac::identity::StageBinding;
use gesta_iac::record::{MAX_COUNTER, transport::canonical};
use gesta_iac::registry::intent::{Intent, Reply, Request as Mutation};
use gesta_iac::registry::{Error as Refusal, Metadata, Project};
use gesta_state::http::{Method, REQUEST_HEADER, Request};

impl RegistryClient {
    /// Send a private, durable intent. On response loss reopen the same intent, never
    /// generate replacement ids. A registration receipt is not current writer authority.
    pub async fn send(&self, intent: Intent) -> Result<Reply, Error> {
        let mutation = intent.into_request();
        let (path, id) = match &mutation {
            Mutation::Initialize(init) => {
                if self.pin.get().is_some() {
                    self.check_store(init.store)?;
                }
                ("/v2/initialize", init.request)
            }
            Mutation::CreateProject(project) => {
                self.check_store(project.store)?;
                ("/v2/projects", project.request)
            }
            Mutation::Register(stage) => {
                self.check_store(stage.store)?;
                ("/v2/register", stage.request)
            }
        };
        // The method and path encode the operation. Its id goes only in the header.
        let mut args = serde_json::to_value(&mutation).map_err(|_| Refusal::BadRequest)?;
        let fields = args.as_object_mut().ok_or(Refusal::BadRequest)?;
        fields.remove("kind");
        fields.remove("request");
        let request = Request::new(Method::Post, path)
            .header(REQUEST_HEADER, id.to_string())
            .header("content-type", "application/json")
            .body(canonical(&args).map_err(|_| Refusal::BadRequest)?);
        match mutation {
            Mutation::Initialize(init) => {
                let receipt: Metadata = self.request(request).await?;
                if receipt.store != init.store
                    || receipt.default_project != init.default_project
                    || receipt.membership_generation != 1
                {
                    return Err(Error::InvalidResponse);
                }
                self.pin.set(Some(receipt.store));
                Ok(Reply::Initialized(receipt))
            }
            Mutation::CreateProject(project) => {
                let receipt: Project = self.request(request).await?;
                if receipt.project != project.project
                    || receipt.name != project.name
                    || !valid_generation(
                        receipt.membership_generation,
                        project.expected_membership_generation,
                    )
                {
                    return Err(Error::InvalidResponse);
                }
                Ok(Reply::ProjectCreated(receipt))
            }
            Mutation::Register(stage) => {
                let receipt: StageBinding = self.request(request).await?;
                self.check_store(receipt.store())?;
                if receipt.project() != stage.project
                    || receipt.stack() != stage.stack
                    || receipt.stage() != stage.stage
                    || receipt.address().stack_name() != stage.stack_name
                    || receipt.address().stage() != stage.stage_name
                    || !valid_generation(
                        receipt.registered_at(),
                        stage.expected_membership_generation,
                    )
                {
                    return Err(Error::InvalidResponse);
                }
                Ok(Reply::Registered(receipt))
            }
        }
    }
}

// Re-registering an existing id may return its original, earlier generation.
fn valid_generation(actual: u64, expected: u64) -> bool {
    expected < MAX_COUNTER && (1..=expected + 1).contains(&actual)
}
