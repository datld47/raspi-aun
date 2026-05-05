from my_mqtt import MyMqtt
import threading
import queue
import time
from datetime import datetime as dt
from datetime import timezone
import requests
from iot_base_model import FarmReading
import random
import json
from threading import Lock



##====================================================================================================########

lock_data_pump=Lock()
pump={
    "pump_id": "pump_1", 
    "current_status": 0, 
    "total_runtime_s": 0
}


##=============================Xu ly thoi gian=========================================================#######
def get_now_timestamp():
    timestamp =  dt.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]+'Z'
    return timestamp


###===========================  xử lý mqtt giao tiếp với node esp32 ========================================####

mqtt_queue_rx=queue.Queue()
pi_id='pi_1'

client_id_1=f'master_{pi_id}'
broker_local_ip='localhost'
broker_local_port=1883

topics_sub=[
    'local/node/+/heartbeat',
    'local/node/+/data',
]

client_mqtt_1=MyMqtt(
    client_id_1,broker_local_ip,broker_local_port,topics_sub,mqtt_queue_rx)

def thread_1_mqtt_handler():
    print("Bắt đầu connect mqtt broker local...")
    client_mqtt_1.client_connect()
    while True:
        msg=mqtt_queue_rx.get()
        if client_mqtt_1.callback_msg_error(msg):
            continue
        if isinstance(msg, dict):
            topic=msg['topic']
            #print(f"topic:{topic}")
            #print(f"data: {msg['data']}")
            if topic.startswith('local/node/') and topic.endswith('/heartbeat'):
                parts = topic.split('/')
                node_id = parts[2]
                print(f"[{node_id}][HB]:{msg['data']}")
            elif topic.startswith('local/node/') and topic.endswith('/data'):
                parts = topic.split('/')
                node_id = parts[2]
                print(f"[{node_id}][DATA]:{msg['data']}")


###=============================  xử lý  giao tiếp mqtt với server django ========================================####

broker_server_ip='54.66.51.43'
broker_server_port=1883
topics_sub_2=[
    f'server/pi/{pi_id}/control',
    f'server/pi/{pi_id}/notify' 
]
client_id_2=f'client_{pi_id}'
mqtt_queue_rx_2=queue.Queue()

client_mqtt_2=MyMqtt(
    client_id_2,broker_server_ip,broker_server_port,topics_sub_2,mqtt_queue_rx_2)

def thread_2_mqtt_handler():
    print("Bắt đầu connect mqtt broker server...")
    client_mqtt_2.client_connect()
    while True:
        msg=mqtt_queue_rx_2.get()
        if client_mqtt_2.callback_msg_error(msg):
            continue
        print(msg)
        if isinstance(msg, dict):
            topic=msg['topic']
            if topic.startswith('server/pi/') and topic.endswith('/control'):
                parts = topic.split('/')
                node_id = parts[2]
                data=msg['data']
                #print(f"[{node_id}][CONTROL]:{msg['data']}")
                if data['device_type']=='pump' and data['pump_id']=='pump_1':
                    cmd=data['command']
                    with lock_data_pump:
                        if cmd=='ON':
                            pump['current_status']=1
                        elif cmd=='OFF':
                            pump['current_status']=0
                
            elif topic.startswith('server/pi/') and topic.endswith('/notify'):
                parts = topic.split('/')
                node_id = parts[2]
                print(f"[{node_id}][NOTIFY]:{msg['data']}")
                

##================================================================================================================###
URL_TELEMETRY_LIVE=f'api/v1/pi/{pi_id}/telemetry/live/'
URL_TELEMETRY_SYNC=f'api/v1/pi/{pi_id}/telemetry/sync/'
http_server_ip='54.66.51.43'
http_server_port=5600

def get_url(url):
    url= f"http://{http_server_ip}:{http_server_port}/{url}"
    print(url)
    return url
def upload_data(data, url,timeout=20):
    try:
        start_time = time.time()
        response = requests.post(url, json=data, timeout=timeout)
        if response.status_code == 200:
            duration = time.time() - start_time
            print(f"✅ {duration:.2f}s")
        else:
            print(f"❌ upload loi ! Mã lỗi: {response.status_code}")
    except Exception as e:
        print(f"❌ Lỗi kết nối: {e}")

http_queue_rx=queue.Queue()

def thread_3_http_upload_handler():
    print('thread 3 api upload handler')
    while True:
        msg=http_queue_rx.get()
        type=msg['type']
        if type=='TELEMETRY_LIVE':
            data=msg['data']
            upload_data(data,get_url(URL_TELEMETRY_LIVE),3)
        elif type=='TELEMETRY_SYNC':
            pass

##===============================================================================================================##

if __name__=="__main__":
    thread_1_mqtt=threading.Thread(target=thread_1_mqtt_handler,daemon=True)
    thread_1_mqtt.start()
    thread_2_mqtt=threading.Thread(target=thread_2_mqtt_handler,daemon=True)
    thread_2_mqtt.start()
    thread_3_http_upload=threading.Thread(target=thread_3_http_upload_handler,daemon=True)
    thread_3_http_upload.start()
    time_scan=5
    try:
        while True:
            data=FarmReading(
                node_id='client_pi_1_1',
                temperature=random.randint(20,50),
                humidity=random.randint(30,95),
                soil_moisture=random.randint(30,95),
                plant_age_weeks=1,
                timestamp=get_now_timestamp()
            ).to_dict()
            
            with lock_data_pump:
                data['pumps']=pump

            #print(data)     
            http_queue_rx.put({
                'type':'TELEMETRY_LIVE',
                'data':data
            })
            time.sleep(time_scan)
            with lock_data_pump:
                if pump['current_status']==1:
                    pump['total_runtime_s']=pump['total_runtime_s']+time_scan
                else:
                    pump['total_runtime_s']=0
              
    except Exception as error:
        print(f"\n[System] Đang tắt hệ thống...{error}")
        client_mqtt_1.close()
        client_mqtt_2.close()