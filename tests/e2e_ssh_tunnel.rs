mod common;

// SSH tunnel gateway tests are stubs — the server-side listener is not yet
// implemented. Once the feature lands, replace these with real E2E tests that
// verify: (1) the gateway port accepts connections, (2) SSH proxy command
// establishes a tunnel, (3) data flows through the tunnel correctly.

#[tokio::test]
#[ignore] // TODO: SSH tunnel gateway not yet implemented
async fn test_ssh_tunnel_gateway_basic() {}

#[tokio::test]
#[ignore] // TODO: SSH tunnel gateway not yet implemented
async fn test_ssh_tunnel_proxy_command() {}
