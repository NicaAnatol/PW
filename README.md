# Proiect PCD - Aplicație Client-Server pentru Procesare Date Geospațiale

## Membri echipă
- M1: Nica Anatol 
- M2: Madalina Nechifor 
- M3: Marton Andrada 
- M4: Maryna Oleksandr 

## Tema aleasă
Aplicație client-server pentru procesarea datelor geospațiale.  
Serverul primește puncte geografice din fișiere sau input direct și execută operații precum:
- calculul distanței totale
- simplificarea traseelor (Douglas-Peucker)
- filtrarea după bounding box (bbox)

Sistemul include:
- client obișnuit (CLI) în C și Python
- client admin ncurses
- server multi-threaded

## Nivel implementat
- [x] Nivel A
- [x] Nivel B
- [x] Nivel C

## Funcționalități

### Server
- suport multi-client (socket INET + select)
- autentificare utilizatori (login/register)
- procesare date geospațiale
- coadă de task-uri (queue + thread + semafor)
- statistici server
- blacklist IP și domeniu
- monitorizare directoare cu inotify (Nivel C)
- servicii web REST pe port 8080 (Nivel C)
- timeout automat sesiuni inactive (Nivel C)

### Operații geospațiale
- calcul distanță (Haversine / GEOS)
- simplificare traseu (Douglas-Peucker)
- filtrare bounding box
- distanță între două puncte
- afișare segmente traseu

### Client (C / Python)
- upload fișiere: CSV, GPX, GeoJSON
- upload_raw fișiere (chunked, 8192B)
- introducere manuală puncte
- status task, result task, cancel task
- download rezultat procesare (CSV)
- interfață CLI

### Admin 
- interfață cu meniu navigabil
- vizualizare statistici server
- listă clienți activi
- istoric comenzi
- coadă de procesare
- sesiuni active
- terminare sesiuni 
- blocare/deblocare IP
- blocare/deblocare domeniu
- anulare task 
- forțare deconectare client 

## Modificari pentru Milestone 2

### Transfer fișiere bidirectional
- `upload_raw` – upload fișier brut în chunk-uri de 8192 bytes (client - server)
- `download <task_id>` – descărcare fișier rezultat CSV (server - client)

### Procesare asincronă
- returnare imediată `task_id` la upload
- interogare status: `status <task_id>`
- obținere rezultate: `result <task_id>`

### Persistență task-uri
- task-uri finalizate mutate în `completed_head`
- păstrare 5 minute, cleanup automat

### Blacklist
- `BLOCK_IP <ip>` / `UNBLOCK_IP <ip>`
- `BLOCK_DOMAIN <domain>` / `UNBLOCK_DOMAIN <domain>`

### Administrare
- `CANCEL <task_id>` – anulare task aflat în așteptare/procesare
- `FORCE_DISCONNECT <session_id>` – închidere forțată socket client

### Protocol
- câmp `requestID` în antet pentru corelare cerere-răspuns
- clientul verifică potrivirea ID-urilor

### Client admin
- citire completă răspunsuri în `send_command()` 

### Generare fișier rezultat
- CSV generat în `processing/outgoing/task_X_result.csv`
- format: `lat,lon,distance_to_next_km`

## Extensii pentru Nivel C

### Sincronizare avansată
- `pthread_barrier_t` pentru sincronizarea pornirii celor 6 thread-uri principale
- `sem_t` (semafor binar) pentru notificarea cozii de task-uri, înlocuind pipe-ul anonim
- `pthread_cond_t` + `pthread_cond_timedwait` pentru monitorizarea sesiunilor cu timeout

### Notificare asincronă cu inotify
- Serverul monitorizează directoarele `processing/uploads/` și `processing/outgoing/`
- La închiderea unui fișier încărcat (`IN_CLOSE_WRITE`), se creează automat un task în coadă
- La scrierea unui fișier rezultat în `outgoing/`, se trimite notificare asincronă clientului (`OPR_ASYNC_NOTIFY`)
- Clientul afișează mesaj: `[ASYNC] Task X completed. Use 'result X' to get results.`

### Servicii Web / REST (HTTP)
- Serverul rulează un thread dedicat pe portul 8080
- Endpoint-uri suportate:
  - `POST /api/login` – autentificare (JSON)
  - `POST /api/upload?bbox=...&epsilon=...` – încărcare  parametri
  - `GET /api/task/{id}` – status task
  - `GET /api/task/{id}/result` – rezultat task (JSON)
  - `DELETE /api/task/{id}` – anulare task
  - `GET /api/stats` – statistici server
- Testare cu `curl` sau Postman

### Socket-uri neconectate pentru Admin
- Clientul administrativ folosește `SOCK_DGRAM` (UNIX datagram)
- Serverul răspunde cu `sendto()` la aceeași adresă

### Timeout sesiuni și thread de monitorizare
- Thread separat verifică la fiecare 15 secunde sesiunile inactive > 60 secunde
- Sesiunile expirate sunt eliminate automat, socket-urile sunt închise

### Procese copil (fork test)
- Comanda `PROCESSES` din admin creează un proces copil care rulează 5 secunde
- Demonstrează utilizarea `fork()`, `wait()` și actualizarea statisticilor

### Captură și analiză Wireshark
- Se va realiza o captură a traficului pe porturile 18081 (protocol binar) și 8080 (HTTP)
- Se va analiza structura mesajelor, corelarea `requestID`, transferul chunked și notificările asincrone

## Tehnologii utilizate
- C (POSIX)
- socket-uri INET și UNIX (inclusiv DGRAM pentru admin)
- pthreads (thread-uri, mutex, cond, barrier)
- semafor (`sem_t`)
- pipe anonim (fallback, înlocuit parțial de semafor)
- inotify (monitorizare directoare)
- fork()/wait() (procese)
- ncurses (interfață admin)
- GEOS (operații geospațiale, opțional)
- librării standard: libm, libpthread

## Compilare și rulare
```bash
make
make admin_client
make ordinary_client
