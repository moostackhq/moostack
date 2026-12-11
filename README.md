# Moostack

<!-- demo:start -->
![mooctl creating a cluster, deploying an app and adding a server, in a terminal](.github/demo.gif)

These commands took 98 seconds on two local VMs of 2 CPUs and 2 GB each, running Debian 13; the recording shortens the waits. The app's certificate is self-signed there: on servers with public addresses it comes from Let's Encrypt.

```sh
mooctl cluster init demo --ssh-key ~/.ssh/id_ed25519
mooctl cluster node-add -y server1
mooctl cluster status
cd hello
mooctl deploy -y
curl https://hello.example.com
mooctl cluster node-add -y server2
mooctl cluster status
```
<!-- demo:end -->

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/moostackhq/moostack/main/install.sh | sh
```
