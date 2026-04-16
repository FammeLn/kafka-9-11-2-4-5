# KafkaSecurityDemo-Chapter11

Учебный Maven-проект (Java 17+) для практической демонстрации главы 11  
**«Securing Kafka»** из книги **Kafka: The Definitive Guide (2nd Edition)**.

## Быстрый запуск через скрипт

```bash
cd kafka-11
chmod +x run-demo.sh
./run-demo.sh insecure
```

Режимы скрипта:

- `./run-demo.sh insecure` — поднимает локальный Kafka без security (для сравнения) и запускает demo-mode `insecure`.
- `./run-demo.sh secure` — запускает demo-mode `secure` (ожидает уже настроенный secure Kafka).
- `./run-demo.sh both` — сначала `insecure`, затем `secure`.

---

## 1. Настройка Kafka-брокера с SSL + SASL + ACL (KRaft)

Ниже — минимальный пример для демонстрации.  
В `server.properties` добавьте:

```properties
# KRaft base
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
listeners=SASL_SSL://:9092,CONTROLLER://:9093
advertised.listeners=SASL_SSL://localhost:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,SASL_SSL:SASL_SSL

# TLS / SSL
ssl.keystore.location=/absolute/path/broker.keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit
ssl.truststore.location=/absolute/path/broker.truststore.jks
ssl.truststore.password=changeit
ssl.client.auth=required

# SASL/PLAIN
sasl.enabled.mechanisms=PLAIN
sasl.mechanism.inter.broker.protocol=PLAIN
listener.name.sasl_ssl.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="broker-admin" \
  password="broker-admin-secret" \
  user_app-ok="app-ok-secret" \
  user_app-denied="app-denied-secret" \
  user_broker-admin="broker-admin-secret";

# Authorization (ACL)
# KRaft authorizer (современный эквивалент ACL-подхода из главы, вместо ZooKeeper AclAuthorizer)
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:broker-admin
allow.everyone.if.no.acl.found=false
```

> Для ZooKeeper-кластеров в этой роли исторически использовался `kafka.security.authorizer.AclAuthorizer`.

---

## 2. Генерация keystore, truststore и JAAS/credentials

Пример генерации (упрощённо, для демо):

```bash
mkdir -p certs && cd certs

# 1) CA
openssl req -new -x509 -keyout ca-key -out ca-cert -days 365 -passout pass:changeit -subj "/CN=demo-ca"

# 2) Broker keystore + CSR
keytool -keystore broker.keystore.jks -alias localhost -validity 365 -genkey -keyalg RSA \
  -storepass changeit -keypass changeit -dname "CN=localhost"
keytool -keystore broker.keystore.jks -alias localhost -certreq -file broker.csr -storepass changeit
openssl x509 -req -CA ca-cert -CAkey ca-key -in broker.csr -out broker-signed.crt -days 365 -CAcreateserial -passin pass:changeit
keytool -keystore broker.keystore.jks -alias CARoot -import -file ca-cert -storepass changeit -noprompt
keytool -keystore broker.keystore.jks -alias localhost -import -file broker-signed.crt -storepass changeit -noprompt

# 3) Client keystore + CSR
keytool -keystore client.keystore.jks -alias app-ok -validity 365 -genkey -keyalg RSA \
  -storepass changeit -keypass changeit -dname "CN=app-ok"
keytool -keystore client.keystore.jks -alias app-ok -certreq -file client.csr -storepass changeit
openssl x509 -req -CA ca-cert -CAkey ca-key -in client.csr -out client-signed.crt -days 365 -CAcreateserial -passin pass:changeit
keytool -keystore client.keystore.jks -alias CARoot -import -file ca-cert -storepass changeit -noprompt
keytool -keystore client.keystore.jks -alias app-ok -import -file client-signed.crt -storepass changeit -noprompt

# 4) Truststore (for clients)
keytool -keystore client.truststore.jks -alias CARoot -import -file ca-cert -storepass changeit -noprompt
```

Для SASL/PLAIN в этом проекте используется inline `sasl.jaas.config` (без отдельного JAAS-файла).

---

## 3. ACL через `kafka-acls.sh`

Создайте топики:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic security-demo-allowed --partitions 1 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic security-demo-restricted --partitions 1 --replication-factor 1
```

Дайте ACL только пользователю `app-ok` на `security-demo-allowed`:

```bash
kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal User:app-ok --operation Read --topic security-demo-allowed --group security-demo-group
kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal User:app-ok --operation Write --topic security-demo-allowed
```

Пользователю `app-denied` ACL не выдавайте — это и даст ожидаемый `Authorization denied`.

---

## 4. Команды запуска демо

### Вариант A: insecure (сравнение с небезопасным режимом)

```bash
cd kafka-11
./run-demo.sh insecure
```

### Вариант B: secure (SSL + SASL/PLAIN + ACL)

```bash
cd kafka-11
export DEMO_BOOTSTRAP_SERVERS=localhost:9092
export DEMO_ALLOWED_TOPIC=security-demo-allowed
export DEMO_DENIED_TOPIC=security-demo-restricted
export DEMO_SSL_TRUSTSTORE_LOCATION=/absolute/path/certs/client.truststore.jks
export DEMO_SSL_TRUSTSTORE_PASSWORD=changeit
export DEMO_SSL_KEYSTORE_LOCATION=/absolute/path/certs/client.keystore.jks
export DEMO_SSL_KEYSTORE_PASSWORD=changeit
export DEMO_SSL_KEY_PASSWORD=changeit
export DEMO_SASL_ALLOWED_USERNAME=app-ok
export DEMO_SASL_ALLOWED_PASSWORD=app-ok-secret
export DEMO_SASL_DENIED_USERNAME=app-denied
export DEMO_SASL_DENIED_PASSWORD=app-denied-secret

./run-demo.sh secure
```

---

## 5. Что ожидать в консоли

Примеры:

- `[SECURE] 🔐 Authentication: SSL + SASL/PLAIN успешно (producer principal=app-ok)`
- `[SECURE] 🛡️ Authorization: ACL разрешил produce в топик "security-demo-allowed"`
- `[ERROR] ❌ Authorization denied — соответствует разделу "AclAuthorizer". action=produce, topic=security-demo-restricted`

---

## Как это связано с главой 11

- **Locking Down Kafka**: insecure vs secure режимы показывают, почему “open cluster” опасен.
- **Security Protocols (SSL и SASL)**: secure-клиенты используют `security.protocol=SASL_SSL`, TLS и SASL/PLAIN.
- **Authentication**: идентификация клиента через сертификаты + логин/пароль SASL.
- **Authorization**: ACL на топики/consumer group; отказ при отсутствии прав демонстрируется в коде.
- **Encryption**: транспортное шифрование через TLS.
- **Reauthentication**: в логах и README показано, как использовать `connections.max.reauth.ms` (на стороне брокера).
- **Security updates without downtime**: ротация сертификатов/ACL поэтапно без полного останова.
- **Security Considerations**: проект подчёркивает принцип least privilege и разделение “allowed” vs “denied” principal.

