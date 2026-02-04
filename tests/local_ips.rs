#![cfg(system_deps)]

use common::{pict_rs_fjall_config, pict_rs_test_config, with_pict_rs, PictRsResult};

mod common;

#[test]
fn sled_can_not_proxy_local_address() {
    let address = "127.0.0.1:9700";

    let config = pict_rs_test_config(address);

    with_pict_rs(config, || no_proxy(address)).unwrap();
}

#[test]
fn fjall_can_not_proxy_local_address() {
    let address = "127.0.0.1:9701";

    let config = pict_rs_fjall_config(address);

    with_pict_rs(config, || no_proxy(address)).unwrap();
}

async fn no_proxy(address: &'static str) {
    let client = reqwest::Client::new();

    let hosts = ["127.0.0.1", "localhost", "[::1]", "[2001:db8::1]"];

    for host in hosts {
        let response = client
            .get(format!(
                "http://{address}/image/original?proxy=http://{host}/image.jpg"
            ))
            .send()
            .await
            .expect("send request");

        let proxy = response
            .json::<PictRsResult<serde_json::Value>>()
            .await
            .expect("valid response");

        match proxy {
            PictRsResult::Ok(_) => panic!("should have errored"),
            PictRsResult::Err { msg, code } => {
                assert_eq!(
                    msg, "Proxy url resolves to local address",
                    "Invalid error message for host {host}"
                );
                assert_eq!(
                    code, "download-file-error",
                    "Invalid error code for host {host}"
                );
            }
        }
    }
}
