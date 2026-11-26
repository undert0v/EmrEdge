# Architecture Decision Record (ADR)

| ID | Karar | Gerekçe | Durum |
|---|---|---|---|
| D1 | **Dil:** Python 3.11+ asyncio | CV ile uyumlu, hızlı geliştirme | Kabul |
| D2 | **PLC:** OpenPLC, Modbus TCP | Docker'a uygun, açık kaynak ve ücretsiz | Kabul |
| D3 | **OPC UA:** asyncua simülatörü | OpenPLC'ye OPC UA modülü bağlamadan bağımsız servis olarak koşturulacak | Kabul |
| D4 | **Teslimat Semantiği:** at-least-once ve `(gw, seq)` ile tekilleştirme | Basit, dayanıklı ve endüstriyel MQTT standartlarına uygun | Kabul |
| D5 | **Taşma Politikası:** Disk dolduğunda en eski telemetri atılır, olaylar/alarmlar korunur | Kesinti durumunda kritik durum değişimleri önceliklidir | Kabul |
| D6 | **Broker:** Mosquitto 2.0 (Kullanıcı & ACL) | Hafif, kararlı ve yaygın endüstri standardı | Kabul |
| D7 | **MQTT Kütüphanesi:** aiomqtt (paho 2.x asyncio) | asyncio event loop ile yerel entegrasyon | Kabul |
| D8 | **OPC UA Polling & Status Dönüşümü:** `read_data_value` kullanımı, StatusCode eşleme (`is_good` -> GOOD, `is_uncertain` -> STALE, `is_bad` -> BAD) ve `SourceTimestamp` saklanması | Şartname Bölüm 3.4 gereksinimi; aygıt zaman damgası korunur | Kabul |
| D9 | **OPC UA Subscription Arayüz Tasarımı:** `supports_push` ve `stream()` protokol sözleşmesi genişletmesi | Supervisor'ı bozmadan push-tabanlı veri akışına zemin hazırlar | Kabul |
| D10 | **SQLite durability:** WAL and `NORMAL` by default, with optional `FULL` or `EXTRA` | Process-crash tests verify committed data. Up to one scheduled batch can remain in memory. | Accepted |
| D11 | **Retention:** Row count, live SQLite pages and sample age | The byte limit is independent of WAL and reusable free pages. Capacity pruning prefers the oldest telemetry, then events. | Accepted |
| D12 | **OpenPLC demo:** Build a pinned upstream v3 revision and compile the checked-in ST program on startup | Compose can provision the simulator without web UI setup. | Verified in Docker Compose |
