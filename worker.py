import socket
import threading
import json
import time
import sys
import math

sys.set_int_max_str_digits(100000) 

HOST = '127.0.0.1'
PORT = 8080

if len(sys.argv) < 2:
    print("Vui lòng nhập ID cho Worker! Ví dụ: python3 worker.py 1")
    sys.exit(1)

WORKER_ID = int(sys.argv[1])

def send_heartbeat(sock):
    while True:
        try:
            heartbeat_msg = {"type": "HEARTBEAT", "worker_id": WORKER_ID}
            sock.sendall((json.dumps(heartbeat_msg) + '\n').encode('utf-8'))
            time.sleep(2) 
        except:
            break

def execute_task(sock, task_id, n):
    print(f"[COMPUTE] Đang xử lý Task {task_id} (Tính giai thừa của {n})...")
    start_time = time.time()
    result = math.factorial(n) 
    duration = time.time() - start_time
    
    result_str = str(result)
    short_result = result_str[:15] + "... (Độ dài: " + str(len(result_str)) + " chữ số)"
    
    try:
        result_msg = {"type": "RESULT", "worker_id": WORKER_ID, "task_id": task_id, "output": short_result}
        sock.sendall((json.dumps(result_msg) + '\n').encode('utf-8'))
        print(f"[SUCCESS] Đã hoàn thành Task {task_id} sau {duration:.4f} giây.")
    except:
        print(f"[ERROR] Không gửi được kết quả của Task {task_id}")

def main():
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((HOST, PORT))
    except:
        print("[ERROR] Không kết nối được tới Master Node.")
        return

    register_msg = {"type": "REGISTER", "worker_id": WORKER_ID, "cpu_cores": 4}
    sock.sendall((json.dumps(register_msg) + '\n').encode('utf-8'))
    
    threading.Thread(target=send_heartbeat, args=(sock,), daemon=True).start()
    print(f"[WORKER {WORKER_ID}] Đã đăng ký thành công. Đang đợi nhận việc...")

    buffer = ""
    while True:
        try:
            data = sock.recv(4096).decode('utf-8')
            if not data: break
            
            buffer += data
            while '\n' in buffer:
                line, buffer = buffer.split('\n', 1)
                if not line: continue
                
                message = json.loads(line)
                if message.get("type") == "TASK":
                    task_id = message.get("task_id")
                    n = message.get("input")
                    threading.Thread(target=execute_task, args=(sock, task_id, n)).start()
        except:
            break
    sock.close()

if __name__ == "__main__":
    main()
