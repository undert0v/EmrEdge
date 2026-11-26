# EmrEdge

EmrEdge, Modbus TCP ve OPC UA kaynaklarından veri okuyan ve MQTT üzerinden yayımlayan bir Python edge gateway projesidir. Gateway, ölçüm değerlerini ve kalite bilgilerini normalleştirir, kayıtları SQLite kuyruğuna yazar ve Mosquitto'ya MQTT QoS 1 ile gönderir.

## Hızlı başlangıç

Docker ve Docker Compose yüklüyse PowerShell'de proje kökünden şu komutları çalıştırın. İlk derlemede OpenPLC kaynak koddan derlenir.

```powershell
Set-Location edge-gateway
if (-not (Test-Path .env)) {
    "MQTT_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -Encoding ASCII .env
}
docker compose up --build -d
Invoke-RestMethod http://localhost:9100/health
```

Demo ortamı OpenPLC, bir OPC UA kazan simülatörü ve Mosquitto içerir. Prometheus metrikleri `http://localhost:9100/metrics` adresindedir. Ortamı durdurup SQLite birimini korumak için `edge-gateway/` dizininde `docker compose down` çalıştırın.

## Proje rehberi

- [Gateway README'si](edge-gateway/README.md) canlı demo kaydını, MQTT mesajlarını izleme komutlarını, teslimat davranışını ve test adımlarını içerir.
- [Mimari](edge-gateway/docs/architecture.md) veri akışını ve bileşenleri açıklar.
- [Etiket yapılandırması](edge-gateway/tags.yml) veri kaynaklarını ve etiket kurallarını tanımlar.
- [Test sonuçları](edge-gateway/docs/chaos-results.md) kesinti ve toparlanma senaryolarındaki ölçümleri içerir.
