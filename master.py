import socket
import threading
import json
import time

HOST = '127.0.0.1'
PORT = 8080

workers = {}      
task_queue = []   
tasks_status = {} 

for i in range(1, 101):
    task_queue.append({"task_id": i, "operation": "factorial", "input": 5000 + i * 100})
    tasks_status[i] = {"status": "READY", "worker_id": None, "input": 5000 + i * 100}

lock = threading.Lock() 

def handle_worker(conn, addr):
    global task_queue
    worker_id = None
    buffer = ""
    while True:
        try:
            data = conn.recv(4096).decode('utf-8')
            if not data: break
            
            buffer += data
            while '\n' in buffer:
                line, buffer = buffer.split('\n', 1)
                if not line: continue
                
                message = json.loads(line)
                msg_type = message.get("type")
                w_id = message.get("worker_id")
                
                with lock:
                    if msg_type == "REGISTER":
                        worker_id = w_id
                        workers[w_id] = {"status": "Alive", "last_heartbeat": time.time(), "load": 0, "conn": conn}
                        print(f"[REGISTER] Worker {w_id} kết nối thành công từ {addr}!")
                        
                    elif msg_type == "HEARTBEAT":
                        if w_id in workers and workers[w_id]["status"] == "Alive":
                            workers[w_id]["last_heartbeat"] = time.time()
                            
                    elif msg_type == "RESULT":
                        t_id = message.get("task_id")
                        output = message.get("output")
                        print(f"[RESULT] Worker {w_id} xong Task {t_id}. Kết quả: {str(output)}")
                        if t_id in tasks_status: 
                            tasks_status[t_id]["status"] = "COMPLETED"
                        if w_id in workers: 
                            workers[w_id]["load"] = max(0, workers[w_id]["load"] - 1)
        except:
            break

    if worker_id and worker_id in workers:
        with lock: 
            workers[worker_id]["status"] = "FAILED"
    conn.close()

def start_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen()
    print(f"[MASTER] Đang chờ các Worker tại port {PORT}...")
    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_worker, args=(conn, addr), daemon=True).start()

def scheduler_thread():
    global task_queue
    while True:
        time.sleep(0.5)
        with lock:
            if not task_queue: continue
            alive_workers = {k: v for k, v in workers.items() if v["status"] == "Alive"}
            if not alive_workers: continue
            
            best_worker_id = min(alive_workers, key=lambda w: alive_workers[w]["load"])
            task = task_queue.pop(0)
            t_id = task["task_id"]
            
            tasks_status[t_id]["status"] = "RUNNING"
            tasks_status[t_id]["worker_id"] = best_worker_id
            alive_workers[best_worker_id]["load"] += 1
            
            try:
                task_msg = {"type": "TASK", "task_id": t_id, "operation": task["operation"], "input": task["input"]}
                alive_workers[best_worker_id]["conn"].sendall((json.dumps(task_msg) + '\n').encode('utf-8'))
                print(f"[SCHEDULER] Giao Task {t_id} cho Worker {best_worker_id}")
            except:
                task_queue.insert(0, task)
                tasks_status[t_id]["status"] = "READY"

def heartbeat_monitor():
    while True:
        time.sleep(2)
        with lock:
            current_time = time.time()
            for w_id, info in list(workers.items()):
                if info["status"] == "Alive" and (current_time - info["last_heartbeat"] > 6):
                    print(f"[❗ FAILURE] Worker {w_id} sập (quá 6s không heartbeat)!")
                    info["status"] = "FAILED"
                    for t_id, t_info in tasks_status.items():
                        if t_info["worker_id"] == w_id and t_info["status"] == "RUNNING":
                            print(f"[RECOVERY] Khôi phục Task {t_id} từ RUNNING -> READY để giao máy khác.")
                            t_info["status"] = "READY"
                            t_info["worker_id"] = None
                            task_queue.insert(0, {"task_id": t_id, "operation": "factorial", "input": t_info["input"]})

if __name__ == "__main__":
    threading.Thread(target=start_server, daemon=True).start()
    threading.Thread(target=scheduler_thread, daemon=True).start()
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
    while True: time.sleep(1)
