# esp32-status

ESP32-S3-N16R8 的只读状态页（GitHub Pages）。

- 页面：`Index.html`（注意大写 I，仓库里就是这个名字）
- 访问：https://tusi920.github.io/esp32-status/Index.html
- 数据源：公网 MQTT（hivemq / emqx 双服务器自动切换），每 10 秒刷新
- 板子：MicroPython，固定 IP 192.168.1.88

页面里的 token 是只读的 MQTT 通道口令，不是 GitHub 的凭据。
