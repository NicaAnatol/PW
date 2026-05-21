#!/bin/bash

echo -e "\nLogin..."
SESSION=$(curl -s -X POST http://localhost:8080/api/login \
  -H "Content-Type: application/json" \
  -d '{"username":"user1","password":"pass1"}' | grep -o '"session_id":[0-9]*' | cut -d: -f2)

if [ -z "$SESSION" ]; then
    echo "Eroare: Nu s-a putut autentifica"
    exit 1
fi
echo "Session ID: $SESSION"

echo -e "\nStatistici server"
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/stats | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/stats


echo -e "\nUpload fișier"
RESPONSE=$(curl -s -H "X-Session-ID: $SESSION" -X POST "http://localhost:8080/api/upload?bbox=44,48,20,30&epsilon=0.5" \
  -H "Content-Type: application/json" \
  -d '{"filename":"test.gpx"}')

echo "Raspuns upload: $RESPONSE"
TASK_ID=$(echo $RESPONSE | grep -o '"task_id":[0-9]*' | cut -d: -f2)
echo "Task ID: $TASK_ID"

if [ -z "$TASK_ID" ]; then
    TASK_ID=1
fi

echo -e "\nStatus task"
sleep 2
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID

echo -e "\nRezultat task"
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID/result | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID/result


echo -e "\nCreare fisier GPX de test"
mkdir -p processing/uploads
cat > processing/uploads/1000_test.gpx << 'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<gpx version="1.1" creator="Test">
  <trk>
    <trkseg>
      <trkpt lat="44.4268" lon="26.1025"/>
      <trkpt lat="45.7489" lon="21.2087"/>
      <trkpt lat="46.7712" lon="23.6236"/>
    </trkseg>
  </trk>
</gpx>
EOF
echo "Fisier GPX creat: processing/uploads/1000_test.gpx"


echo -e "\nUpload cu fisier"
RESPONSE2=$(curl -s -H "X-Session-ID: $SESSION" -X POST "http://localhost:8080/api/upload?bbox=44,48,20,30&epsilon=0.5" \
  -H "Content-Type: application/json" \
  -d '{"filename":"test.gpx"}')
echo "Răspuns: $RESPONSE2"

TASK_ID2=$(echo $RESPONSE2 | grep -o '"task_id":[0-9]*' | cut -d: -f2)
echo "Task ID 2: $TASK_ID2"

echo -e "\nAsteapta procesare"
sleep 3


echo -e "\nStatus task nou"
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2 | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2

echo -e "\nRezultat task nou"
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2/result | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2/result

echo -e "\nAnulează task"
curl -s -H "X-Session-ID: $SESSION" -X DELETE http://localhost:8080/api/task/$TASK_ID2 | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" -X DELETE http://localhost:8080/api/task/$TASK_ID2

echo -e "\nStatus dupa anulare"
curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2 | python3 -m json.tool 2>/dev/null || curl -s -H "X-Session-ID: $SESSION" http://localhost:8080/api/task/$TASK_ID2
