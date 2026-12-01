# Offline TLS certificate provisioning

`nekodb-admin` can create an offline ECDSA P-256 certificate authority and
issue NekoDB-compatible server and application client certificates. The
commands use Go's standard `crypto/x509` implementation. They do not start a
listener, edit daemon configuration, install trust, or contact an external
service.

## Create an offline authority

Use a protected operator machine and new absolute output paths:

```sh
nekodb-admin pki-ca \
  --certificate /secure/nekodb/ca.crt \
  --private-key /secure/nekodb/ca.key
```

The command creates a self-signed CA valid for ten years. Keep `ca.key` offline
and do not mount it into NekoDB, Neko-Tori, or a container. The CA certificate
is public trust material. This command does not create an intermediate CA or
provide hardware-backed key custody.

## Issue the server certificate

The server certificate contains the exact DNS SAN NekoDB clients must verify:

```sh
nekodb-admin pki-server \
  --ca-certificate /secure/nekodb/ca.crt \
  --ca-private-key /secure/nekodb/ca.key \
  --dns-name nekodb.internal.example \
  --certificate /secure/nekodb/server.crt \
  --private-key /secure/nekodb/server.key \
  --valid-for 2160h
```

Configure the daemon with `NEKODB_SERVER_CERT_FILE`,
`NEKODB_SERVER_KEY_FILE`, and `NEKODB_CLIENT_CA_FILE`. The DNS name must match
the name configured by every client. Wildcards, IP literals, and non-ASCII DNS
names are rejected; issue a DNS SAN matching the actual client configuration.

## Issue one client identity per application

Issue a separate certificate for each application principal:

```sh
nekodb-admin pki-client \
  --ca-certificate /secure/nekodb/ca.crt \
  --ca-private-key /secure/nekodb/ca.key \
  --application nekotori \
  --certificate /secure/nekotori/client.crt \
  --private-key /secure/nekotori/client.key \
  --valid-for 2160h
```

The client certificate receives the NekoDB identity URI
`spiffe://nekodb.local/apps/nekotori`; the server maps that URI to the
`nekotori` principal policy. The principal must still be explicitly configured
with the intended role, namespaces, and operation grants. Certificate issuance
does not grant database permissions by itself. Neko-Tori accepts the resulting
certificate, key, and CA through its documented NekoDB client settings.

Leaf validity is limited to one hour through 397 days. The command prints the
certificate identity, serial, and expiry, but never prints private key bytes.
The serial can be added to the server's revocation list. Issuing a certificate
does not automatically update revocation policy or reload running processes.

## File safety and rotation limits

All output paths must be absolute and new; existing files are never replaced.
Private keys are published before their matching certificate. The two-file
pair is not an atomic filesystem transaction: if publication is interrupted,
inspect both paths before retrying and keep any generated private key secure.
Unix private-key files are created with mode `0600`. Windows private-key files
use a protected DACL granting access only to the current account. The output
directory remains under the operator's control and should be restricted to the
operator or secret-provisioning account before issuing keys.

For renewal, issue into new paths, validate the certificate and identity, then
perform the deployment's controlled file switch and reload. Unix daemon
`SIGHUP` reload and Windows restart behavior are documented in the server
operations guide. Keep the prior certificate and key available until the new
identity has been verified. This tooling does not automate CA rotation,
certificate renewal, service cutover, or revocation distribution, and it does
not provide a zero-downtime guarantee.

The tests verify CA and leaf constraints, DNS and URI SANs, key matching,
expiry bounds, no-replace behavior, private-key file ACLs on the Windows test
host, and a synthetic TLS 1.3/mTLS NekoDB health request. They do not validate
production CA custody, network deployment, or an external certificate
lifecycle.
