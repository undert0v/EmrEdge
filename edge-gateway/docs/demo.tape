Output docs/demo-terminal.gif
Set Shell "bash"
Set FontSize 17
Set Width 1200
Set Height 580

Type "docker compose ps"
Enter
Sleep 2s

Type "curl -fsS localhost:9100/health"
Enter
Sleep 2s

Type "docker compose exec -T mosquitto sh -ec 'mosquitto_sub -u gateway -P \"$MQTT_PASSWORD\" -q 1 -v -t \"plant/line1/#\" -C 5 -W 15'"
Enter
Sleep 7s
