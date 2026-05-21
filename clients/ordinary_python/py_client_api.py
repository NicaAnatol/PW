#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import requests
import json
import time
import os

BASE_URL = "http://localhost:8080"
API_URL = f"{BASE_URL}/api"

USERNAME = "user1"
PASSWORD = "pass1"

def test_api():
    
    print("\n1. Login")
    login_data = {
        "username": USERNAME,
        "password": PASSWORD
    }
    
    response = requests.post(f"{API_URL}/login", json=login_data)
    print(f"Raspuns login: {response.text}")
    
    if response.status_code != 200:
        print("Eroare la autentificare")
        return
    
    session_id = response.json().get("session_id")
    headers = {"X-Session-ID": str(session_id)}
    print(f"Session ID obtinut: {session_id}")
    
    print("\nStatistici server")
    response = requests.get(f"{API_URL}/stats", headers=headers)
    print(f"Statistici: {response.text}")
    
    print("\nCreare fisier GPX de test")
    os.makedirs("processing/uploads", exist_ok=True)
    
    gpx_content = '''<?xml version="1.0" encoding="UTF-8"?>
<gpx version="1.1" creator="Test Script">
  <trk>
    <trkseg>
      <trkpt lat="44.4268" lon="26.1025"/>
      <trkpt lat="45.7489" lon="21.2087"/>
      <trkpt lat="46.7712" lon="23.6236"/>
    </trkseg>
  </trk>
</gpx>'''
    
    gpx_filename = f"processing/uploads/{session_id}_test.gpx"
    with open(gpx_filename, "w") as f:
        f.write(gpx_content)
    print(f"Fisier GPX creat: {gpx_filename}")
    
    print("\nUpload fisier")
    upload_data = {"filename": "test.gpx"}
    
    response = requests.post(
        f"{API_URL}/upload?bbox=44,48,20,30&epsilon=0.5",
        json=upload_data,
        headers=headers
    )
    print(f"Raspuns upload: {response.text}")
    
    if response.status_code != 200:
        print("Eroare la upload!")
        return
    
    task_id = response.json().get("task_id")
    print(f"Task ID creat: {task_id}")
    
    print("\nAsteptare procesare (3 secunde)...")
    time.sleep(3)
    
    print("\nStatus task")
    response = requests.get(f"{API_URL}/task/{task_id}", headers=headers)
    print(f"Status task: {response.text}")
    
    print("\nRezultat task")
    response = requests.get(f"{API_URL}/task/{task_id}/result", headers=headers)
    print(f"Rezultat: {response.text}")
    
    print("\nAl doilea upload cu segmente")
    response = requests.post(
        f"{API_URL}/upload?bbox=44,48,20,30&epsilon=0.5&segments=1",
        json=upload_data,
        headers=headers
    )
    print(f"Raspuns al doilea upload: {response.text}")
    
    task_id2 = response.json().get("task_id")
    print(f"Task ID : {task_id2}")
    
    print("\nAsteptare procesare")
    time.sleep(3)
    
    print("\nRezultat al doilea task")
    if task_id2:
        response = requests.get(f"{API_URL}/task/{task_id2}/result", headers=headers)
        print(f"Rezultat task : {response.text}")
    else:
        print("Nu s-a putut crea task-ul pentru segmente")
    
    print("\n11. Upload cu distanta între puncte")
    response = requests.post(
        f"{API_URL}/upload?bbox=44,48,20,30&epsilon=0.5&segments=1&idx1=1&idx2=3",
        json=upload_data,
        headers=headers
    )
    print(f"Raspuns upload distanta: {response.text}")
    
    task_id3 = response.json().get("task_id")
    print(f"Task ID : {task_id3}")
    
    print("\nAsteptare procesare")
    time.sleep(3)
    
    print("\nRezultat task cu distanta")
    if task_id3:
        response = requests.get(f"{API_URL}/task/{task_id3}/result", headers=headers)
        print(f"Rezultat distanta: {response.text}")
    else:
        print("Nu s-a putut crea task-ul pentru distanta")
    
    print("\nAnuleaza task")
    response = requests.delete(f"{API_URL}/task/{task_id}", headers=headers)
    print(f"Raspuns anulare: {response.text}")
    
    print("\nStatus dupa anulare")
    response = requests.get(f"{API_URL}/task/{task_id}", headers=headers)
    print(f"Status dupa anulare: {response.text}")
    
    print("\nStatistici finale")
    response = requests.get(f"{API_URL}/stats", headers=headers)
    print(f"Statistici finale: {response.text}")
    
    print("\nTest endpoint inexistent")
    response = requests.get(f"{API_URL}/invalid", headers=headers)
    print(f"Status code: {response.status_code}")
    print(f"Raspuns: {response.text}")
    
    print("\ntestare finalizata")

if __name__ == "__main__":
    try:
        test_api()
    except requests.exceptions.ConnectionError:
        print("Eroare: Nu se poate conecta la server")
    except Exception as e:
        print(f"Eroare: {e}")
