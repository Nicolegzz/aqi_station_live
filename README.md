# AQI 站点实时抓取

这个项目只做当前需求：每小时抓取实时空气质量观测站数据，输出一个站点 CSV。

数据源顺序：

1. 主源：环境总站 `https://air.cnemc.cn:18007/`，按 `config/city_code.csv` 的城市列表抓取站点实时数据。
2. 补充源：`http://pc.weathercn.com/air/rank?partner=&p_source=&p_type=jump&areatype=&order=0#855`，用于补总站覆盖不到的城市/站点。
3. 降级：如果总站整体异常，会只用气象网补充清单输出一份当前小时文件。

CNEMC 主源正常时，如果 weathercn 补充源不可用或页面结构变化，程序会记录告警并继续输出 CNEMC 数据；该文件不会包含本次未能补到的 weathercn 站点。CNEMC 主源整体异常时仍需 weathercn 可用才能生成降级文件。

输出列固定为：

```text
city_code,stationcode,datatime,latitude,longitude,pm25,so2,aqi,co,no2,o3,pm10,primarypollutant
```

其中 `co` 按截图习惯从总站的 mg/m3 乘以 1000 输出。气象网缺少经纬度、标准站点编码或 CO 时留空；如需补齐，可以直接编辑 `config/supplement_cities.csv` 的 `city_code/stationcode/latitude/longitude`。

## 安装

```bash
cd /Users/zhenzhen.gong/Documents/Codex/2026-07-07/xian/outputs/aqi_station_live
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

## 立即运行一次

```bash
python aqi_station_live.py --output-dir data --log-file logs/aqi_station_live.log
```

输出路径示例：

```text
data/2026/0707/2026070710_st.csv
```

## 每小时 25 分钟启动

推荐用 cron：

```bash
25 * * * * cd /Users/zhenzhen.gong/Documents/Codex/2026-07-07/xian/outputs/aqi_station_live && /Users/zhenzhen.gong/Documents/Codex/2026-07-07/xian/outputs/aqi_station_live/.venv/bin/python aqi_station_live.py --output-dir data --log-file logs/aqi_station_live.log
```

也可以用常驻进程：

```bash
python aqi_station_live.py --daemon --run-minute 25 --output-dir data --log-file logs/aqi_station_live.log
```

## 常用参数

```bash
# 只测试前 3 个城市，不抓补充源
python aqi_station_live.py --limit-cities 3 --no-supplement --output-dir data_test

# 强制抓取所有补充城市，即使总站已有同名城市
python aqi_station_live.py --force-supplement --output-dir data

# 禁用补充源，只输出总站站点
python aqi_station_live.py --no-supplement --output-dir data
```
