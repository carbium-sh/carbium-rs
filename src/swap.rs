use serde_json::json;

use crate::transport::arg;
use crate::{Carbium, Error, ErrorKind, Result, Swap, SwapParams};

impl Carbium {
    /// One `swap` call for a swap your app pays for, on any pair: `payer` is your app's own wallet. It covers the
    /// network fee and the rents and is not paid back; `repaid`, `network_fee_lamports`, `lend_lamports`,
    /// `payer_max_lamports` and `payer_accounts` in the answer say what that can cost it. The payer signs key 0, the
    /// user key 1. Leave `params.fee_payer` unset: it names a payer that is paid back.
    pub async fn swap_sponsored(&self, params: &SwapParams, payer: &str) -> Result<Swap> {
        if params.fee_payer.is_some() {
            return Err(Error::new(
                ErrorKind::Request,
                "fee_payer is set already: name one payer",
            )
            .with_method("swap"));
        }
        let mut sent = arg(params)?;
        sent["fee_payer"] = json!({ "key": payer, "repaid": false });
        self.request("swap", Some(sent)).await
    }
}
