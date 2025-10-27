# COMP5339 Assignment 2 执行步骤


### Step 0: 测试 MQTT 连接

bash
python src/step0_test_mqtt_connection.py



### Step 1: MQTT Broker 管理


bash
./mqtt_config/step1.1_start_broker.sh              # 启动
./mqtt_config/step1.2_check_broker_status.sh       # 状态


### Step 1.1:（这个是用来终止broker的，正常不需要）

完成练习后，使用 `./mqtt_config/step1.3_stop_broker.sh` 关闭本地 MQTT Broker。



### Step 2: 数据抓取（Task 1+2）

bash
python src/step2_retrieve_data.py



**生成文件**:
- `data/raw/nem_facilities_metadata.csv` (515 行)
- `data/processed/nem_facility_power_emissions_5min.csv` (668,353 行)
- `data/processed/nem_market_price_demand_5min.csv` (10,061 行)



### Step 3: MQTT 发布（Task 3）

**选择一（推荐）**：发布测试消息（2000 条）
bash
python src/step3_mqtt_publisher.py --max-messages 2000 &


**选择二**：发布所有消息（慢）
bash
python src/step3_mqtt_publisher.py &



### Step 4: 地图可视化仪表板（Task 4）

### 打开另外一个terminal（终端），再进行操作！

1. **构建跨库映射（Step 4.1）依赖 Assignment 1 DuckDB 与 Step 2 生成的元数据。默认会在 `data/processed/facility_crosswalk.csv` 写入结果。**
   bash
   python src/step4.1_build_crosswalk.py

 

2. **确保依赖安装 Step 4.4 需要 Streamlit、PyDeck、DuckDB 等库。如首次运行，请执行：**
   bash
   pip install -r requirements.txt
   

3. **启动地图仪表板（Step 4.4）保持 Step 3 发布器运行或重新启动发布器（建议使用 `--max-messages` 测试批次）。然后运行：***
   bash
   streamlit run src/step4.4_streamlit_dashboard.py
   


完成练习后，务必使用 `./mqtt_config/step1.3_stop_broker.sh` 关闭本地 MQTT Broker。

