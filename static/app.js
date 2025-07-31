let ws = null;

function connect() {
    ws = new WebSocket("ws://localhost:8000/ws");
    ws.onmessage = event => {
        document.getElementById('msg').textContent = event.data;
    };
}
function sendNoti(noti_id) {
    fetch('/send-msg/' + noti_id, {method: 'POST'});
}
function addNoti(workflow_id) {
    fetch('/add-noti/' + workflow_id, {method: 'POST'})
        .then(r => r.json())
        .then(d => {
            if (d.status === 'ok') {
                // Fetch updated notifications just for this workflow
                fetch('/get-notis/' + workflow_id)
                    .then(resp => resp.json())
                    .then(data => {
                        let html = "";
                        for (const noti of data.notis) {
                            let short_msg = noti.Message.slice(0, 50).replace(/["']/g,"");
                            html += '<button onclick="sendNoti(' + noti.Notification_Id + ')" style="margin:2px;">' + short_msg + '...</button><br>';
                        }
                        document.getElementById('notis_' + workflow_id).innerHTML = html;
                    });
            }
        });
}
connect();
