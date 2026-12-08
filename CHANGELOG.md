# Changelog

## 2026-12-08

* First version: CFK 3.4.1 operator, KRaft (1 controller), 2 brokers, 2 Schema Registry, Control Center 2.2.0, Connect with Datagen 0.7.4, Flink operator and CMF 2.5.1 in namespace `confluent`.
* Moved here from the `ibmas-upgrade-watsonx` work. Scripts use `scripts/connect.sh` for login (bastion, kubeconfig, token or password) and read route hosts from the cluster.
