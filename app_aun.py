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

mqtt_queue_rx=queue.Queue()
pi_id='pi_1'

client_id_1=f'{pi_id}_local'
broker_local_ip='localhost'
broker_local_port=1883

topics_sub=[
    'esp/+/data'
]

client_mqtt_1=MyMqtt(
    client_id_1,broker_local_ip,broker_local_port,topics_sub,mqtt_queue_rx)

def thread_1_mqtt_handler():
    print("Bắt đầu connect mqtt broker local...")
    client_mqtt_1.client_connect()
    while True:
        msg=mqtt_queue_rx.get()
        print(msg)
        if client_mqtt_1.callback_msg_error(msg):
            continue
        if isinstance(msg, dict):
            topic=msg['topic']
            if topic.startswith('esp/') and topic.endswith('/data'):
                parts = topic.split('/')
                node_id = parts[2]
                print(f"[{node_id}][DATA]:{msg['data']}")


if __name__=="__main__":
    thread_1_mqtt=threading.Thread(target=thread_1_mqtt_handler,daemon=True)
    thread_1_mqtt.start()
    try:
        while True:
            input('')
            print('Nhập thông số điều khiển điều khiển:')
            esp_id = input('Nhập esp id:')
            device_id=input('Nhập esp device id:')
            cmd=input('Nhập lệnh điều khiển: ON/OFF:')
            topic_pub=f'esp/{esp_id}/cmd'
            print(topic_pub)
            payload={'device_id':device_id,'command':cmd}
            client_mqtt_1.client_publish(topic_pub,payload)
                  
    except Exception as error:
        print(f"\n[System] Đang tắt hệ thống...{error}")
        client_mqtt_1.close()