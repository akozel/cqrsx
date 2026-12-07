//! The mail service of the example: an e-mail is a line in the log. A real application calls its
//! mail provider here and passes [`Mail::id`] as the provider's idempotency key.
use crate::shared::application::mail::{Mail, MailRefused, MailService};
use async_trait::async_trait;
use cqrsx_core::mutex::lock;
use std::{collections::HashSet, sync::Mutex};

/// Logs every e-mail once: the ids it has sent stand in for the provider's idempotency keys (they
/// live as long as the process, a provider keeps them for good).
#[derive(Debug, Default)]
pub struct LogMailer {
    sent: Mutex<HashSet<String>>,
}

#[async_trait]
impl MailService for LogMailer {
    async fn send(&self, mail: Mail) -> Result<(), MailRefused> {
        let first = lock(&self.sent, "log_mailer.sent").insert(mail.id.clone());
        if first {
            tracing::info!(id = %mail.id, to = %mail.to, "{}", mail.subject);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_e_mail_sent_again_is_still_one_e_mail() {
        let mailer = LogMailer::default();
        let mail = Mail {
            id: "e_ticket:1".into(),
            to: "fox".parse().unwrap(),
            subject: "Your e-ticket".into(),
        };
        assert_eq!(mailer.send(mail.clone()).await, Ok(()));
        assert_eq!(mailer.send(mail).await, Ok(()));
        assert_eq!(mailer.sent.lock().unwrap().len(), 1);
    }
}
