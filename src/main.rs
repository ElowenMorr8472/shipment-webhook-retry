use std::env;
use std::process::Command;
use std::thread::sleep;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const BASE_URL: &str = "https://api.infrai.cc/v1";
// The copied client pattern is base_url="https://api.infrai.cc/v1" with one key.

#[derive(Debug, Clone, PartialEq, Eq)]
enum DeliveryError {
    MissingKey,
    Transport(String),
    Api { code: String, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ShipmentEvent {
    shipment_id: String,
    event_id: String,
    status: String,
    proof_of_delivery: Option<String>,
    exception: Option<String>,
}

impl ShipmentEvent {
    fn payload(&self) -> String {
        let proof = self.proof_of_delivery.as_deref().unwrap_or("");
        let exception = self.exception.as_deref().unwrap_or("");
        format!(
            "{{\"event_id\":\"{}\",\"shipment_id\":\"{}\",\"status\":\"{}\",\"proof_of_delivery\":\"{}\",\"exception\":\"{}\"}}",
            self.event_id, self.shipment_id, self.status, proof, exception
        )
    }
}

fn retry_delay(attempt: u32, retry_after_seconds: Option<u64>) -> Duration {
    Duration::from_secs(retry_after_seconds.unwrap_or_else(|| 1_u64 << attempt.min(5)))
}

struct InfraiClient {
    key: String,
    base_url: &'static str,
}

impl InfraiClient {
    fn from_env() -> Result<Self, DeliveryError> {
        let key = env::var("INFRAI_API_KEY").map_err(|_| DeliveryError::MissingKey)?;
        Ok(Self {
            key,
            base_url: BASE_URL,
        })
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> Result<String, DeliveryError> {
        let mut attempt = 0;
        loop {
            let mut command = Command::new("curl");
            command.args(["-sS", "-X", method, "-w", "\n%{http_code}"]);
            command.args(["-H", &format!("Authorization: Bearer {}", self.key)]);
            command.args(["-H", "Content-Type: application/json"]);
            if let Some(json) = body {
                command.args(["--data", json]);
            }
            command.arg(format!("{}{}", self.base_url, path));

            let output = command
                .output()
                .map_err(|e| DeliveryError::Transport(e.to_string()))?;
            if !output.status.success() {
                return Err(DeliveryError::Transport(
                    String::from_utf8_lossy(&output.stderr).into(),
                ));
            }
            let raw = String::from_utf8_lossy(&output.stdout).into_owned();
            let (envelope, status) = raw.rsplit_once('\n').unwrap_or((&raw, "0"));

            // Decode the business envelope before deciding what the HTTP status means.
            if envelope.contains("\"ok\":false") {
                let code = extract_string(envelope, "code").unwrap_or_else(|| "API_ERROR".into());
                let message = extract_string(envelope, "message")
                    .unwrap_or_else(|| "request rejected".into());
                return Err(DeliveryError::Api { code, message });
            }
            let status_code = status.parse::<u16>().unwrap_or(0);
            if status_code == 429 && attempt < 5 {
                let retry_after = extract_number(envelope, "retry_after");
                sleep(retry_delay(attempt, retry_after));
                attempt += 1;
                continue;
            }
            if status_code >= 500 || status_code == 0 {
                if attempt < 5 {
                    sleep(retry_delay(attempt, None));
                    attempt += 1;
                    continue;
                }
                return Err(DeliveryError::Transport(format!("HTTP {}", status_code)));
            }
            return Ok(envelope.to_owned());
        }
    }

    fn create_queue(&self, name: &str) -> Result<String, DeliveryError> {
        self.request(
            "POST",
            "/queue/create",
            Some(&format!("{{\"name\":\"{}\"}}", name)),
        )
    }

    fn publish(&self, queue: &str, event: &ShipmentEvent) -> Result<String, DeliveryError> {
        self.request(
            "POST",
            "/queue/publish",
            Some(&format!(
                "{{\"queue\":\"{}\",\"payload\":{}}}",
                queue,
                event.payload()
            )),
        )
    }

    fn register_webhook(&self, url: &str, secret: &str) -> Result<String, DeliveryError> {
        self.request(
            "POST",
            "/account/webhooks/register",
            Some(&format!(
                "{{\"url\":\"{}\",\"events\":[\"queue.dlq\"],\"secret\":\"{}\"}}",
                url, secret
            )),
        )
    }

    fn delivery_history(&self, webhook_id: &str) -> Result<String, DeliveryError> {
        self.request(
            "GET",
            &format!("/account/webhooks/deliveries/{}", webhook_id),
            None,
        )
    }

    fn delete_queue(&self, queue: &str) -> Result<String, DeliveryError> {
        self.request("DELETE", &format!("/queue/delete/{}", queue), None)
    }

    fn delete_webhook(&self, webhook_id: &str) -> Result<String, DeliveryError> {
        self.request(
            "DELETE",
            &format!("/account/webhooks/delete/{}", webhook_id),
            None,
        )
    }
}

fn extract_string(json: &str, field: &str) -> Option<String> {
    let marker = format!("\"{}\":\"", field);
    let start = json.find(&marker)? + marker.len();
    let rest = &json[start..];
    Some(rest.split('"').next()?.to_owned())
}

fn extract_number(json: &str, field: &str) -> Option<u64> {
    let marker = format!("\"{}\":", field);
    let start = json.find(&marker)? + marker.len();
    json[start..]
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

fn should_retry(error: &DeliveryError) -> bool {
    matches!(error, DeliveryError::Transport(_))
}

fn main() -> Result<(), DeliveryError> {
    let client = InfraiClient::from_env()?;
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| DeliveryError::Transport(error.to_string()))?
        .as_nanos();
    let queue = format!("shipment-events-{}", suffix);
    let webhook_url = env::var("SHIPMENT_WEBHOOK_URL")
        .unwrap_or_else(|_| "https://example.test/webhooks/shipments".into());
    let webhook_secret =
        env::var("SHIPMENT_WEBHOOK_SECRET").unwrap_or_else(|_| "local-demo-secret".into());
    client.create_queue(&queue)?;
    let mut webhook_id = None;
    let result = (|| {
        let event = ShipmentEvent {
            shipment_id: "shp_2048".into(),
            event_id: "evt_2048_delivered".into(),
            status: "delivered".into(),
            proof_of_delivery: Some("pod/photo-2048.jpg".into()),
            exception: None,
        };
        client.publish(&queue, &event)?;
        let webhook = client.register_webhook(&webhook_url, &webhook_secret)?;
        println!("queued shipment event: {}", event.event_id);
        println!("webhook registration: {}", webhook);
        if let Some(id) = extract_string(&webhook, "webhook_id") {
            webhook_id = Some(id.clone());
            println!("delivery history: {}", client.delivery_history(&id)?);
        }
        Ok(())
    })();
    let webhook_cleanup = webhook_id
        .as_deref()
        .map(|id| client.delete_webhook(id))
        .transpose();
    let cleanup = client.delete_queue(&queue);
    result
        .and(webhook_cleanup.map(|_| ()))
        .and(cleanup.map(|_| ()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_failures_are_retryable_but_api_rejections_are_terminal() {
        assert!(should_retry(&DeliveryError::Transport(
            "connection reset".into()
        )));
        assert!(!should_retry(&DeliveryError::Api {
            code: "INVALID_ARGUMENT".into(),
            message: "bad event".into()
        }));
    }

    #[test]
    fn event_id_is_present_in_the_published_payload() {
        let event = ShipmentEvent {
            shipment_id: "s1".into(),
            event_id: "e1".into(),
            status: "exception".into(),
            proof_of_delivery: None,
            exception: Some("address".into()),
        };
        assert!(event.payload().contains("\"event_id\":\"e1\""));
        assert!(event.payload().contains("\"exception\":\"address\""));
    }
}
