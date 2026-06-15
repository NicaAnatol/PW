#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <ctype.h>
#include <pthread.h>
#include <sys/socket.h>      // pentru socket, connect, send, recv
#include <netinet/in.h>      // pentru struct sockaddr_in, htons
#include <arpa/inet.h>       // pentru inet_addr
#include <errno.h>
#include <sys/stat.h>        // pentru mkdir
#include <sys/select.h>
#include <time.h>
#include <stdarg.h>
#include <gtk/gtk.h>
#include <ncurses.h>

#define CLIENT_MAX_INPUT 1024
#define MAX_POINTS 100000
#define OPR_LOGIN  10
#define OPR_CHECK_TASK  20
#define OPR_REGISTER    11 
#define OPR_GET_RESULT  21

#define OPR_UPLOAD_GEO   1   // upload fisier geografic
#define OPR_GET_DISTANCE 2   // calcul distanta
#define OPR_GET_BBOX     3   // obtinere bounding box
#define OPR_SIMPLIFY     4   // simplificare traseu
#define OPR_GET_STATUS   5   // status server
#define OPR_BYE          6   // inchidere conexiune
#define OPR_CANCEL_TASK  32
#define OPR_UPLOAD_FILE  50
#define OPR_DOWNLOAD_FILE 51
#define OPR_ASYNC_NOTIFY 60 

// Date globale ale clientului curent
static char current_user[64] = "";   // numele utilizatorului autentificat
static int session_id = 0;           // ID-ul sesiunii active
static int sock = -1;                // socket-ul de comunicare cu serverul
static char server_host[64] = "127.0.0.1";  // Adresa serverului (poate fi suprascrisa)
static int server_port = 18081;            // Portul serverului (poate fi suprascris)

// Interfata ncurses
static WINDOW *menu_win = NULL;
static WINDOW *out_win = NULL;
static WINDOW *input_win = NULL;
static int curses_active = 0;
static int menu_selected = 0;

// Request ID generator
static int next_request_id = 1;
static pthread_mutex_t request_mutex = PTHREAD_MUTEX_INITIALIZER;

typedef struct pointMsgType {
    double lat; // latitudine
    double lon; // longitudine
} pointMsgType;

typedef struct msgIntType {
    int msg;
} msgIntType;

ssize_t read_line(int fd, char *buf, size_t size);

typedef struct msgHeaderType {
    int msgSize;    // dimensiunea mesajului
    int clientID;   // ID-ul clientului
    int opID;       // codul operatiei
    int requestID;  // ID-ul cererii (pentru corelare)
} msgHeaderType;

void trim(char *s);
void ui_show_ready_prompt(void);
int get_next_request_id(void);
int writeSingleString(int sock, msgHeaderType h, char *str);
int readSingleInt(int sock, msgIntType *m, int *ret_request_id);
void ui_log(const char *msg);
static int recv_all_timeout(int fd, void *buf, size_t len, int timeout_sec);
static void ui_error_continue(const char *msg);

static int recv_all_timeout(int fd, void *buf, size_t len, int timeout_sec) {
    char *p = (char *)buf;
    size_t got = 0;

    while (got < len) {
        fd_set fds;
        struct timeval tv;
        FD_ZERO(&fds);
        FD_SET(fd, &fds);
        tv.tv_sec = timeout_sec;
        tv.tv_usec = 0;

        int rv = select(fd + 1, &fds, NULL, NULL, &tv);
        if (rv <= 0) {
            errno = (rv == 0) ? ETIMEDOUT : errno;
            return -1;
        }

        ssize_t n = recv(fd, p + got, len - got, 0);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

static void ui_error_continue(const char *msg) {
    char out[512];
    snprintf(out, sizeof(out), "EROARE: %s\n\nPoti continua: alege alta optiune din meniul din stanga.", msg);
    ui_log(out);
}

int peekMsgHeader(int sock, msgHeaderType *h) {
    struct timeval tv = {0, 500000};  // 500ms timeout
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(sock, &fds);
    
    if (select(sock + 1, &fds, NULL, NULL, &tv) <= 0) {
        return -1;  // Timeout sau eroare
    }
    
    char full_header[16];
    ssize_t nb = recv(sock, full_header, sizeof(full_header), MSG_PEEK);
    if (nb != sizeof(full_header)) {
        return -1;
    }
    
    int *parts = (int*)full_header;
    h->msgSize = ntohl(parts[0]);
    h->clientID = ntohl(parts[1]);
    h->opID = ntohl(parts[2]);
    h->requestID = ntohl(parts[3]);
    
    return 0;
}

void consume_async_notifications(int sock) {
    while (1) {
        struct timeval tv = {0, 0};
        fd_set fds;
        FD_ZERO(&fds);
        FD_SET(sock, &fds);
        
        if (select(sock + 1, &fds, NULL, NULL, &tv) <= 0) {
            break;
        }
        
        msgHeaderType h;
        if (peekMsgHeader(sock, &h) != 0) {
            break;
        }
        
        if (h.opID != OPR_ASYNC_NOTIFY) {
            break;
        }
        
        char header[16];
        ssize_t n = recv(sock, header, 16, 0);
        if (n != 16) break;
        
        char len_buf[4];
        n = recv(sock, len_buf, 4, 0);
        if (n != 4) break;
        
        int str_len = ntohl(*(int*)len_buf);
        if (str_len <= 0 || str_len > 256) break;
        
        char *str = malloc(str_len + 1);
        if (!str) break;
        
        n = recv(sock, str, str_len, 0);
        if (n != str_len) {
            free(str);
            break;
        }
        
        str[str_len] = '\0';
        int task_id = atoi(str);
        char msg[256];
        snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed. Use 'result %d' to get results.\n", task_id, task_id);
        write(STDOUT_FILENO, msg, strlen(msg));
        free(str);
    }
}

void ui_log(const char *msg) {
    if (!curses_active || !out_win) {
        write(STDOUT_FILENO, msg, strlen(msg));
        return;
    }
    werase(out_win);
    box(out_win, 0, 0);
    mvwprintw(out_win, 0, 2, " Raspuns server / output ");
    int row = 1, col = 2;
    for (const char *p = msg; *p && row < getmaxy(out_win) - 1; p++) {
        if (*p == '\n') { row++; col = 2; continue; }
        if (col >= getmaxx(out_win) - 2) { row++; col = 2; }
        if (row < getmaxy(out_win) - 1) mvwaddch(out_win, row, col++, *p);
    }
    wrefresh(out_win);
}

static void ui_menu_item(int row, int idx, const char *key, const char *text) {
    if (!curses_active || !menu_win) return;
    if (idx == menu_selected) wattron(menu_win, A_REVERSE);
    mvwprintw(menu_win, row, 2, " %-3s %-21s", key, text);
    if (idx == menu_selected) wattroff(menu_win, A_REVERSE);
}

void ui_draw_menu(void) {
    if (!curses_active || !menu_win) return;
    werase(menu_win);
    box(menu_win, 0, 0);
    mvwprintw(menu_win, 0, 2, " GEO CLIENT ");

    mvwprintw(menu_win, 1, 2, "User: %s", current_user[0] ? current_user : "-");
    mvwprintw(menu_win, 2, 2, "Navigare: ↑/↓ sau j/k");
    mvwprintw(menu_win, 3, 2, "Enter = selecteaza");

    if (!current_user[0]) {
        ui_menu_item(5, 0, "1", "Login");
        ui_menu_item(6, 1, "2", "Register");
        ui_menu_item(7, 2, "q", "Iesire");
    } else {
        ui_menu_item(5, 0, "u", "Upload fisier");
        ui_menu_item(6, 1, "s", "Status task");
        ui_menu_item(7, 2, "r", "Result task");
        ui_menu_item(8, 3, "c", "Cancel task");
        ui_menu_item(9, 4, "d", "Download task");
        ui_menu_item(10, 5, "h", "Help");
        ui_menu_item(11, 6, "q", "Iesire");
    }

    mvwprintw(menu_win, getmaxy(menu_win) - 3, 2, "Taste directe merg si ele");
    mvwprintw(menu_win, getmaxy(menu_win) - 2, 2, "Ex: u, s, r, c, d, q");
    wrefresh(menu_win);
}

void ui_init(void) {
    initscr();
    cbreak();
    noecho();
    keypad(stdscr, TRUE);
    curs_set(1);
    int h, w;
    getmaxyx(stdscr, h, w);
    menu_win = newwin(h - 3, 30, 0, 0);
    out_win = newwin(h - 3, w - 30, 0, 30);
    input_win = newwin(3, w, h - 3, 0);
    keypad(input_win, TRUE);
    keypad(menu_win, TRUE);
    keypad(out_win, TRUE);
    scrollok(out_win, TRUE);
    curses_active = 1;
    ui_draw_menu();
    ui_log("Conectat. Alege 1 pentru login sau 2 pentru register.");
}

void ui_shutdown(void) {
    if (curses_active) {
        endwin();
        curses_active = 0;
    }
}

void ui_show_ready_prompt(void) {
    if (!curses_active || !input_win) return;
    werase(input_win);
    box(input_win, 0, 0);
    mvwprintw(input_win, 1, 2, "Foloseste sagetile si Enter sau tastele directe: 1 2 u s r c d h q");
    wrefresh(input_win);
    wmove(menu_win, 1, 1);
    wrefresh(menu_win);
}

void ui_get_input(const char *prompt, char *buf, size_t size) {
    if (!curses_active || !input_win) {
        write(STDOUT_FILENO, prompt, strlen(prompt));
        read_line(STDIN_FILENO, buf, size);
        trim(buf);
        return;
    }
    werase(input_win);
    box(input_win, 0, 0);
    mvwprintw(input_win, 1, 2, "%s", prompt);
    wrefresh(input_win);
    echo();
    curs_set(1);
    wgetnstr(input_win, buf, (int)size - 1);
    noecho();
    trim(buf);

    werase(input_win);
    box(input_win, 0, 0);
    wrefresh(input_win);
}

int do_login_values(int sock, const char *user, const char *pass) {
    msgHeaderType h;
    h.clientID = 0;
    h.opID = OPR_LOGIN;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    char u[64], p[64];
    snprintf(u, sizeof(u), "%s", user);
    snprintf(p, sizeof(p), "%s", pass);
    writeSingleString(sock, h, u);
    writeSingleString(sock, h, p);
    msgIntType m;
    int recv_req;
    readSingleInt(sock, &m, &recv_req);
    if (recv_req != sent_req) ui_log("Warning: request_id mismatch la login");
    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        current_user[sizeof(current_user) - 1] = '\0';
        char out[256];
        snprintf(out, sizeof(out), "Autentificare reusita!\nUser: %s\nSession ID: %d", current_user, session_id);
        ui_log(out);
        ui_draw_menu();
        return 1;
    }
    ui_log("Autentificare esuata!");
    return 0;
}

int do_register_values(int sock, const char *user, const char *pass) {
    msgHeaderType h;
    h.clientID = 0;
    h.opID = OPR_REGISTER;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    char u[64], p[64];
    snprintf(u, sizeof(u), "%s", user);
    snprintf(p, sizeof(p), "%s", pass);
    writeSingleString(sock, h, u);
    writeSingleString(sock, h, p);
    msgIntType m;
    int recv_req;
    readSingleInt(sock, &m, &recv_req);
    if (recv_req != sent_req) ui_log("Warning: request_id mismatch la register");
    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        current_user[sizeof(current_user) - 1] = '\0';
        char out[256];
        snprintf(out, sizeof(out), "Cont creat cu succes!\nUser: %s\nSession ID: %d", current_user, session_id);
        ui_log(out);
        ui_draw_menu();
        return 1;
    }
    ui_log("Eroare la creare cont!");
    return 0;
}

int writeSingleString(int sock, msgHeaderType h, char *str) {
    int str_len = strlen(str);
    int total_len = 16 + 4 + str_len;
    char *buffer = malloc(total_len);
    if (!buffer) return -1;
    
    int *parts = (int*)buffer;
    parts[0] = htonl(total_len);
    parts[1] = htonl(h.clientID);
    parts[2] = htonl(h.opID);
    parts[3] = htonl(h.requestID);
    parts[4] = htonl(str_len);
    
    memcpy(buffer + 20, str, str_len);
    
    ssize_t sent = send(sock, buffer, total_len, 0);
    free(buffer);
    
    if (sent != total_len) return -1;
    return 0;
}

char* read_single_string(int sock, int *ret_request_id) {
    while (1) {
        char header[16];
        if (recv_all_timeout(sock, header, sizeof(header), 3) != 0) {
            ui_error_continue("serverul nu a raspuns la timp");
            return NULL;
        }

        int op_id = ntohl(((int*)header)[2]);
        int req_id = ntohl(((int*)header)[3]);

        char len_buf[4];
        if (recv_all_timeout(sock, len_buf, sizeof(len_buf), 3) != 0) {
            ui_error_continue("raspuns incomplet");
            return NULL;
        }

        int str_len = ntohl(*(int*)len_buf);
        if (str_len <= 0 || str_len > 65536) {
            ui_error_continue("raspuns invalid");
            return NULL;
        }

        char *str = malloc(str_len + 1);
        if (!str) return NULL;

        if (recv_all_timeout(sock, str, str_len, 3) != 0) {
            free(str);
            ui_error_continue("serverul nu a trimis rezultatul complet");
            return NULL;
        }
        str[str_len] = '\0';

        if (op_id == OPR_ASYNC_NOTIFY) {
            int task_id = atoi(str);
            char msg[256];
            snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed.\n", task_id);
            ui_log(msg);
            free(str);
            continue;
        }

        if (ret_request_id) *ret_request_id = req_id;
        return str;
    }
}

int readSingleInt(int sock, msgIntType *m, int *ret_request_id) {
    while (1) {
        char header[16];
        if (recv_all_timeout(sock, header, sizeof(header), 3) != 0) {
            if (m) m->msg = -1;
            ui_error_continue("serverul nu a raspuns la timp");
            return -1;
        }

        int op_id = ntohl(((int*)header)[2]);
        int req_id = ntohl(((int*)header)[3]);

        if (op_id == OPR_ASYNC_NOTIFY) {
            char len_buf[4];
            if (recv_all_timeout(sock, len_buf, sizeof(len_buf), 3) != 0) return -1;
            int str_len = ntohl(*(int*)len_buf);
            if (str_len > 0 && str_len <= 65536) {
                char *str = malloc(str_len + 1);
                if (str) {
                    if (recv_all_timeout(sock, str, str_len, 3) == 0) {
                        str[str_len] = '\0';
                        int task_id = atoi(str);
                        char msg[256];
                        snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed.\n", task_id);
                        ui_log(msg);
                    }
                    free(str);
                }
            }
            continue;
        }

        char payload[4];
        if (recv_all_timeout(sock, payload, sizeof(payload), 3) != 0) {
            if (m) m->msg = -1;
            ui_error_continue("raspuns incomplet");
            return -1;
        }

        if (ret_request_id) *ret_request_id = req_id;
        if (m) m->msg = ntohl(*(int*)payload);
        return 0;
    }
}

int writeSingleInt(int sock, msgHeaderType h, int value) {
    char buffer[20];
    int *parts = (int*)buffer;
    
    parts[0] = htonl(16);
    parts[1] = htonl(h.clientID);
    parts[2] = htonl(h.opID);
    parts[3] = htonl(h.requestID);
    parts[4] = htonl(value);
    
    ssize_t sent = send(sock, buffer, sizeof(buffer), 0);
    if (sent != sizeof(buffer)) return -1;
    return 0;
}

void check_async_notifications(int sock) {
    struct timeval tv = {0, 0};
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(sock, &fds);
    
    if (select(sock + 1, &fds, NULL, NULL, &tv) > 0) {
        msgHeaderType h;
        if (peekMsgHeader(sock, &h) == 0) {
            char dbg[256];
            snprintf(dbg, sizeof(dbg), "[DEBUG] peekMsgHeader: opID=%d, requestID=%d, msgSize=%d\n", 
                     h.opID, h.requestID, h.msgSize);
            write(STDOUT_FILENO, dbg, strlen(dbg));
            
            if (h.opID == OPR_ASYNC_NOTIFY) {
                snprintf(dbg, sizeof(dbg), "[DEBUG] Processing ASYNC_NOTIFY\n");
                write(STDOUT_FILENO, dbg, strlen(dbg));
                
                char header[16];
                recv(sock, header, 16, 0);
                
                char len_buf[4];
                recv(sock, len_buf, 4, 0);
                int str_len = ntohl(*(int*)len_buf);
                
                snprintf(dbg, sizeof(dbg), "[DEBUG] ASYNC str_len=%d\n", str_len);
                write(STDOUT_FILENO, dbg, strlen(dbg));
                
                if (str_len > 0 && str_len <= 256) {
                    char *str = malloc(str_len + 1);
                    if (str) {
                        recv(sock, str, str_len, 0);
                        str[str_len] = '\0';
                        int task_id = atoi(str);
                        char msg[256];
                        snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed. Use 'result %d' to get results.\n", task_id, task_id);
                        write(STDOUT_FILENO, msg, strlen(msg));
                        free(str);
                    }
                }
            } else {
                snprintf(dbg, sizeof(dbg), "[DEBUG] Not an ASYNC message, skipping\n");
                write(STDOUT_FILENO, dbg, strlen(dbg));
            }
        }
    }
}

int get_next_request_id(void) {
    pthread_mutex_lock(&request_mutex);
    int id = next_request_id++;
    pthread_mutex_unlock(&request_mutex);
    return id;
}

void trim(char *s) {
    if (!s) return;
    char *start = s;
    
    while (*start == ' ' || *start == '\t' || *start == '\n') start++;
    
    if (*start == '\0') { 
        *s = '\0'; 
        return; 
    }
    
    char *end = start + strlen(start) - 1;
    while (end > start && (*end == ' ' || *end == '\t' || *end == '\n')) end--;
    
    *(end + 1) = '\0';
    
    if (start != s) memmove(s, start, strlen(start) + 1);
}

ssize_t read_line(int fd, char *buf, size_t size) {
    ssize_t i = 0;
    char c;
    
    while (i < (ssize_t)size - 1) {
        if (read(fd, &c, 1) <= 0) break;
        if (c == '\n') break;
        buf[i++] = c;
    }
    
    buf[i] = '\0';
    return i;
}

int parse_csv(const char *filename, pointMsgType **points) {
    int fd = open(filename, O_RDONLY);
    if (fd < 0) return -1;
    
    pointMsgType *temp = malloc(sizeof(pointMsgType) * MAX_POINTS);
    if (!temp) {
        close(fd);
        return -1;
    }
    
    char buffer[4096];
    ssize_t bytes;
    int point_count = 0;
    char *line, *next;
    
    while ((bytes = read(fd, buffer, sizeof(buffer) - 1)) > 0 && point_count < MAX_POINTS) {
        buffer[bytes] = '\0';
        line = buffer;
        
        while ((next = strchr(line, '\n')) != NULL && point_count < MAX_POINTS) {
            *next = '\0';
            if (sscanf(line, "%lf,%lf", &temp[point_count].lat, &temp[point_count].lon) == 2) {
                point_count++;
            }
            line = next + 1;
        }
    }
    
    close(fd);
    
    if (point_count == 0) {
        free(temp);
        return -1;
    }
    
    *points = temp;
    return point_count;
}

int parse_gpx(const char *filename, pointMsgType **points) {
    int fd = open(filename, O_RDONLY);
    if (fd < 0) return -1;
    
    pointMsgType *temp = malloc(sizeof(pointMsgType) * MAX_POINTS);
    if (!temp) {
        close(fd);
        return -1;
    }
    
    char buffer[65536];
    ssize_t bytes = read(fd, buffer, sizeof(buffer) - 1);
    close(fd);
    
    if (bytes <= 0) {
        free(temp);
        return -1;
    }
    buffer[bytes] = '\0';
    
    int point_count = 0;
    char *ptr = buffer;
    
    while ((ptr = strstr(ptr, "<trkpt")) != NULL && point_count < MAX_POINTS) {
        char *lat_ptr = strstr(ptr, "lat=\"");
        char *lon_ptr = strstr(ptr, "lon=\"");
        
        if (lat_ptr && lon_ptr) {
            double lat, lon;
            sscanf(lat_ptr + 5, "%lf", &lat);
            sscanf(lon_ptr + 5, "%lf", &lon);
            temp[point_count].lat = lat;
            temp[point_count].lon = lon;
            point_count++;
        }
        ptr++;
    }
    
    if (point_count == 0) {
        free(temp);
        return -1;
    }
    
    *points = temp;
    return point_count;
}

int parse_geojson(const char *filename, pointMsgType **points) {
    int fd = open(filename, O_RDONLY);
    if (fd < 0) return -1;
    
    pointMsgType *temp = malloc(sizeof(pointMsgType) * MAX_POINTS);
    if (!temp) {
        close(fd);
        return -1;
    }
    
    char buffer[65536];
    ssize_t bytes = read(fd, buffer, sizeof(buffer) - 1);
    close(fd);
    
    if (bytes <= 0) {
        free(temp);
        return -1;
    }
    buffer[bytes] = '\0';
    
    int point_count = 0;
    char *ptr = buffer;
    char *coords = strstr(ptr, "\"coordinates\"");
    
    if (coords) {
        char *start = strchr(coords, '[');
        if (start) {
            char *coord_ptr = start;
            while (*coord_ptr && point_count < MAX_POINTS) {
                char *open_bracket = strchr(coord_ptr, '[');
                if (!open_bracket) break;
                char *close_bracket = strchr(open_bracket, ']');
                if (!close_bracket) break;
                char coord_str[256];
                int len = close_bracket - open_bracket - 1;
                if (len > 0 && len < (int)sizeof(coord_str)) {
                    strncpy(coord_str, open_bracket + 1, len);
                    coord_str[len] = '\0';
                    double lon, lat;
                    if (sscanf(coord_str, "%lf , %lf", &lon, &lat) == 2) {
                        temp[point_count].lat = lat;
                        temp[point_count].lon = lon;
                        point_count++;
                    }
                }
                coord_ptr = close_bracket + 1;
            }
        }
    }
    
    if (point_count == 0) {
        free(temp);
        return -1;
    }
    
    *points = temp;
    return point_count;
}

int do_login(int sock) {
    char user[64], pass[64];
    msgHeaderType h;
    
    write(STDOUT_FILENO, "Utilizator: ", 12);
    if (read_line(STDIN_FILENO, user, sizeof(user)) <= 0) return 0;
    trim(user);
    
    write(STDOUT_FILENO, "Parola: ", 8);
    if (read_line(STDIN_FILENO, pass, sizeof(pass)) <= 0) return 0;
    trim(pass);
    
    h.clientID = 0;
    h.opID = OPR_LOGIN;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    writeSingleString(sock, h, user);
    writeSingleString(sock, h, pass);
    
    msgIntType m;
    int recv_req;
    readSingleInt(sock, &m, &recv_req);
    
    if (recv_req != sent_req) {
        char warn[128];
        snprintf(warn, sizeof(warn), "Warning: request_id mismatch! Sent %d, got %d\n", sent_req, recv_req);
        write(STDERR_FILENO, warn, strlen(warn));
    }
    
    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        char buf[128];
        snprintf(buf, sizeof(buf), "Autentificare reusita! Session ID: %d\n", session_id);
        write(STDOUT_FILENO, buf, strlen(buf));
        return 1;
    }
    
    return 0;
}

int do_register(int sock) {
    char user[64], pass[64];
    msgHeaderType h;
    
    write(STDOUT_FILENO, "Nou utilizator: ", 16);
    if (read_line(STDIN_FILENO, user, sizeof(user)) <= 0) return 0;
    trim(user);
    
    write(STDOUT_FILENO, "Parola noua: ", 12);
    if (read_line(STDIN_FILENO, pass, sizeof(pass)) <= 0) return 0;
    trim(pass);
    
    h.clientID = 0;
    h.opID = OPR_REGISTER;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    writeSingleString(sock, h, user);
    writeSingleString(sock, h, pass);
    
    msgIntType m;
    int recv_req;
    readSingleInt(sock, &m, &recv_req);
    
    if (recv_req != sent_req) {
        char warn[128];
        snprintf(warn, sizeof(warn), "Warning: request_id mismatch! Sent %d, got %d\n", sent_req, recv_req);
        write(STDERR_FILENO, warn, strlen(warn));
    }
    
    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        write(STDOUT_FILENO, "Cont creat cu succes!\n", 22);
        char buf[128];
        snprintf(buf, sizeof(buf), "Session ID: %d\n", session_id);
        write(STDOUT_FILENO, buf, strlen(buf));
        return 1;
    }
    
    write(STDERR_FILENO, "Eroare la creare cont!\n", 23);
    return 0;
}

void check_task_status(int task_id) {
    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_CHECK_TASK;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    writeSingleInt(sock, h, task_id);
    
    int recv_req;
    char *status = read_single_string(sock, &recv_req);
    if (status) {
        if (recv_req != sent_req) {
            char warn[128];
            snprintf(warn, sizeof(warn), "Warning: request_id mismatch! Sent %d, got %d\n", sent_req, recv_req);
            write(STDERR_FILENO, warn, strlen(warn));
        }
        char buf[256];
        snprintf(buf, sizeof(buf), "%s\n", status);
        write(STDOUT_FILENO, buf, strlen(buf));
        free(status);
    } else {
        write(STDERR_FILENO, "Eroare la verificarea statusului task-ului\n", 42);
    }
}

void get_task_result(int task_id) {
    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_GET_RESULT;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    writeSingleInt(sock, h, task_id);
    
    int recv_req1, recv_req2, recv_req3;
    char *total_dist_str = read_single_string(sock, &recv_req1);
    char *point_cnt_resp = read_single_string(sock, &recv_req2);
    char *seg_cnt_str = read_single_string(sock, &recv_req3);
    
    if (!total_dist_str || !point_cnt_resp || !seg_cnt_str) {
        write(STDERR_FILENO, "Eroare la primirea rezultatelor\n", 32);
        if (total_dist_str) free(total_dist_str);
        if (point_cnt_resp) free(point_cnt_resp);
        if (seg_cnt_str) free(seg_cnt_str);
        return;
    }
    
    if (recv_req1 != sent_req || recv_req2 != sent_req || recv_req3 != sent_req) {
        char warn[128];
        snprintf(warn, sizeof(warn), "Warning: request_id mismatch in result!\n");
        write(STDERR_FILENO, warn, strlen(warn));
    }
    
    if (strcmp(total_dist_str, "ERROR: result not ready or task not found") == 0) {
        char buf[256];
        snprintf(buf, sizeof(buf), "%s\n", total_dist_str);
        write(STDOUT_FILENO, buf, strlen(buf));
        free(total_dist_str);
        free(point_cnt_resp);
        free(seg_cnt_str);
        return;
    }
    
    double total_distance = atof(total_dist_str);
    int point_count_resp = atoi(point_cnt_resp);
    int segment_count = atoi(seg_cnt_str);
    
    free(total_dist_str);
    free(point_cnt_resp);
    free(seg_cnt_str);
    
    double *segment_distances = NULL;
    if (segment_count > 0 && segment_count < 10000) {
        segment_distances = malloc(sizeof(double) * segment_count);
        for (int i = 0; i < segment_count; i++) {
            int recv_req;
            char *seg_str = read_single_string(sock, &recv_req);
            if (seg_str) {
                segment_distances[i] = atof(seg_str);
                free(seg_str);
            }
        }
    }
    
    int recv_req_dir, recv_req_route, recv_req_has, recv_req_show;
    char *direct_dist_str = read_single_string(sock, &recv_req_dir);
    char *route_dist_str = read_single_string(sock, &recv_req_route);
    char *has_req_str = read_single_string(sock, &recv_req_has);
    char *show_seg_resp = read_single_string(sock, &recv_req_show);
    
    double direct_distance = direct_dist_str ? atof(direct_dist_str) : 0.0;
    double route_distance = route_dist_str ? atof(route_dist_str) : 0.0;
    int has_distance_request = has_req_str ? atoi(has_req_str) : 0;
    int show_segments_resp = show_seg_resp ? atoi(show_seg_resp) : 0;
    
    free(direct_dist_str);
    free(route_dist_str);
    free(has_req_str);
    free(show_seg_resp);
    
    char buf[512];
    snprintf(buf, sizeof(buf), "\n=== REZULTATE DE LA SERVER (Task %d) ===\n", task_id);
    write(STDOUT_FILENO, buf, strlen(buf));
    snprintf(buf, sizeof(buf), "Puncte: %d\n", point_count_resp);
    write(STDOUT_FILENO, buf, strlen(buf));
    snprintf(buf, sizeof(buf), "Distanta totala: %.2f km\n", total_distance);
    write(STDOUT_FILENO, buf, strlen(buf));
    
    if (show_segments_resp && segment_count > 0 && segment_distances) {
        write(STDOUT_FILENO, "\n=== DISTANTE PE SEGMENTE ===\n", 30);
        double total = 0;
        for (int i = 0; i < segment_count; i++) {
            total += segment_distances[i];
            double pct = (total > 0) ? (segment_distances[i] / total) * 100 : 0;
            snprintf(buf, sizeof(buf), "Segment %d-%d: %.2f km (%.1f%%)\n", 
                     i+1, i+2, segment_distances[i], pct);
            write(STDOUT_FILENO, buf, strlen(buf));
        }
    }
    
    if (has_distance_request) {
        write(STDOUT_FILENO, "\n=== DISTANTA INTRE PUNCTE ===\n", 30);
        snprintf(buf, sizeof(buf), "Distanta directa: %.2f km\n", direct_distance);
        write(STDOUT_FILENO, buf, strlen(buf));
        snprintf(buf, sizeof(buf), "Distanta pe traseu: %.2f km\n", route_distance);
        write(STDOUT_FILENO, buf, strlen(buf));
    }
    
    if (segment_distances) free(segment_distances);
}

int send_points_to_server(pointMsgType *points, int point_count, const char *filename, 
                          const char *bbox, double epsilon, int show_segments,
                          int dist_idx1, int dist_idx2) {
    msgHeaderType h;
    char bbox_str[128] = "";
    char epsilon_str[32] = "";
    char segments_str[8] = "";
    char dist1_str[16] = "", dist2_str[16] = "";
    char buf[256];
    
    h.clientID = session_id;
    h.opID = OPR_UPLOAD_GEO;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    char fname[256];
    strncpy(fname, filename, sizeof(fname) - 1);
    writeSingleString(sock, h, fname);
    
    char point_cnt_str[32];
    snprintf(point_cnt_str, sizeof(point_cnt_str), "%d", point_count);
    writeSingleString(sock, h, point_cnt_str);
    
    if (bbox) {
        snprintf(bbox_str, sizeof(bbox_str), "%s", bbox);
    }
    writeSingleString(sock, h, bbox_str);
    
    if (epsilon > 0) {
        snprintf(epsilon_str, sizeof(epsilon_str), "%.6f", epsilon);
    }
    writeSingleString(sock, h, epsilon_str);
    
    snprintf(segments_str, sizeof(segments_str), "%d", show_segments);
    writeSingleString(sock, h, segments_str);
    
    snprintf(dist1_str, sizeof(dist1_str), "%d", dist_idx1);
    snprintf(dist2_str, sizeof(dist2_str), "%d", dist_idx2);
    writeSingleString(sock, h, dist1_str);
    writeSingleString(sock, h, dist2_str);
    
    for (int i = 0; i < point_count; i++) {
        char coord_str[64];
        snprintf(coord_str, sizeof(coord_str), "%.6f,%.6f", points[i].lat, points[i].lon);
        writeSingleString(sock, h, coord_str);
    }
    
    msgIntType task_id_msg;
    int recv_req;
    readSingleInt(sock, &task_id_msg, &recv_req);
    
    if (recv_req != sent_req) {
        char warn[128];
        snprintf(warn, sizeof(warn), "Warning: request_id mismatch! Sent %d, got %d\n", sent_req, recv_req);
        write(STDERR_FILENO, warn, strlen(warn));
    }
    
    int task_id = task_id_msg.msg;
    
    snprintf(buf, sizeof(buf), "\n=== UPLOAD INITIAT ===\nTask ID: %d\n", task_id);
    write(STDOUT_FILENO, buf, strlen(buf));
    write(STDOUT_FILENO, "Folositi 'status <id>' pentru a verifica progresul\n", 49);
    write(STDOUT_FILENO, "Folositi 'result <id>' pentru a obtine rezultatele cand task-ul este finalizat\n", 77);
    
    return task_id;
}

int upload_geo_file(const char *filename, const char *bbox, double epsilon, 
                    int show_segments, int dist_idx1, int dist_idx2) {
    int point_count = 0;
    pointMsgType *points = NULL;
    char buf[256];
    
    const char *ext = strrchr(filename, '.');
    if (ext) {
        if (strcmp(ext, ".gpx") == 0 || strcmp(ext, ".GPX") == 0) {
            point_count = parse_gpx(filename, &points);
        } else if (strcmp(ext, ".geojson") == 0 || strcmp(ext, ".json") == 0) {
            point_count = parse_geojson(filename, &points);
        } else {
            point_count = parse_csv(filename, &points);
        }
    } else {
        point_count = parse_csv(filename, &points);
    }
    
    if (point_count <= 0) {
        write(STDERR_FILENO, "Eroare: nu s-au putut citi punctele\n", 36);
        return -1;
    }
    
    snprintf(buf, sizeof(buf), "Au fost citite %d puncte\n", point_count);
    write(STDOUT_FILENO, buf, strlen(buf));
    
    return send_points_to_server(points, point_count, filename, bbox, epsilon, 
                                  show_segments, dist_idx1, dist_idx2);
}

void print_prompt(void) {
    char prompt[256];
    snprintf(prompt, sizeof(prompt), "\n%s@geoclient> ", current_user);
    write(STDOUT_FILENO, prompt, strlen(prompt));
}

int connect_to_server(void) {
    int s;
    struct sockaddr_in servername;
    
    s = socket(PF_INET, SOCK_STREAM, 0);
    if (s < 0) return -1;
    
    memset(&servername, 0, sizeof(servername));
    servername.sin_family = AF_INET;
    servername.sin_port = htons(server_port);
    servername.sin_addr.s_addr = inet_addr(server_host);
    
    if (connect(s, (struct sockaddr *)&servername, sizeof(servername)) < 0) {
        close(s);
        return -1;
    }
    return s;
}

void print_usage(void) {
    char help[] = 
        "\nComenzi disponibile:\n"
        "  upload <fisier>                                    - Upload simplu\n"
        "  upload --bbox <min_lat,max_lat,min_lon,max_lon> <fisier>\n"
        "  upload --simplify <epsilon> <fisier>               - Simplificare traseu\n"
        "  upload --segments <fisier>                         - Afiseaza distante pe segmente\n"
        "  upload --distance <idx1,idx2> <fisier>             - Distanta intre doua puncte\n"
        "  status <task_id>                                   - Verifica statusul unui task\n"
        "  result <task_id>                                   - Obtine rezultatele unui task finalizat\n"
        "  cancel <task_id>                                   - Anuleaza un task (daca inca nu a fost procesat)\n"
        "  download <task_id>                                 - Descarca fisierul rezultat al unui task finalizat\n"
        "  <lat,lon> [lat,lon ...]                            - Introducere directa puncte\n"
        "  help                                               - Acest mesaj\n"
        "  exit                                               - Iesire\n"
        "\nExemple:\n"
        "  upload test.csv\n"
        "  upload --bbox 44,48,20,30 test.csv\n"
        "  upload --simplify 0.5 test.csv\n"
        "  upload --segments test.csv\n"
        "  upload --distance 1,5 test.csv\n"
        "  status 1\n"
        "  result 1\n"
        "  cancel 1\n"
        "  download 1\n"
        "  44.4268,26.1025 45.7489,21.2087\n";
    write(STDOUT_FILENO, help, strlen(help));
}

void cancel_task_client(int task_id) {
    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_CANCEL_TASK;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    writeSingleInt(sock, h, task_id);
    
    int recv_req;
    char *response = read_single_string(sock, &recv_req);
    if (response) {
        if (recv_req != sent_req) {
            char warn[128];
            snprintf(warn, sizeof(warn), "Warning: request_id mismatch! Sent %d, got %d\n", sent_req, recv_req);
            write(STDERR_FILENO, warn, strlen(warn));
        }
        char buf[256];
        snprintf(buf, sizeof(buf), "%s\n", response);
        write(STDOUT_FILENO, buf, strlen(buf));
        free(response);
    } else {
        write(STDERR_FILENO, "Eroare la anularea task-ului\n", 29);
    }
}

void download_task_result(int task_id) {
    consume_async_notifications(sock);
    char debug[1024];
    
    snprintf(debug, sizeof(debug), "[DEBUG] download_task_result called for task_id=%d\n", task_id);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_DOWNLOAD_FILE;
    h.requestID = get_next_request_id();
    
    snprintf(debug, sizeof(debug), "[DEBUG] Sending download request with requestID=%d\n", h.requestID);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    writeSingleInt(sock, h, task_id);
    
    snprintf(debug, sizeof(debug), "[DEBUG] Waiting for filename from server...\n");
    write(STDOUT_FILENO, debug, strlen(debug));
    
    int recv_req;
    char *filename = read_single_string(sock, &recv_req);
    
    snprintf(debug, sizeof(debug), "[DEBUG] read_single_string returned: filename=%p, recv_req=%d\n", (void*)filename, recv_req);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    if (!filename) {
        write(STDERR_FILENO, "Eroare la primirea numelui fisierului\n", 37);
        return;
    }
    
    snprintf(debug, sizeof(debug), "[DEBUG] Filename content: '%s', length=%zu\n", filename, strlen(filename));
    write(STDOUT_FILENO, debug, strlen(debug));
    
    snprintf(debug, sizeof(debug), "[DEBUG] Waiting for file size from server...\n");
    write(STDOUT_FILENO, debug, strlen(debug));
    
    msgIntType size_msg;
    readSingleInt(sock, &size_msg, &recv_req);
    size_t file_size = size_msg.msg;
    
    snprintf(debug, sizeof(debug), "[DEBUG] Received file_size=%zu, recv_req=%d\n", file_size, recv_req);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    if (strlen(filename) == 0) {
        write(STDERR_FILENO, "Eroare: nume fisier gol primit de la server\n", 43);
        free(filename);
        return;
    }
    
    mkdir("download", 0755);
    
    char output_path[512];
    snprintf(output_path, sizeof(output_path), "download/%s", filename);
    
    snprintf(debug, sizeof(debug), "[CLIENT] Downloading file: %s, size: %zu bytes\n", filename, file_size);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    int out_fd = open(output_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) {
        free(filename);
        char err[128];
        snprintf(err, sizeof(err), "Eroare la crearea fisierului local");
        write(STDERR_FILENO, err, strlen(err));
        write(STDERR_FILENO, "\n", 1);
        return;
    }
    
    snprintf(debug, sizeof(debug), "[DEBUG] Opened output file: %s, fd=%d\n", output_path, out_fd);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    char chunk[8192];
    size_t received = 0;
    int error = 0;
    
    while (received < file_size) {
        size_t to_read = (file_size - received) < sizeof(chunk) ? (file_size - received) : sizeof(chunk);
        ssize_t n = recv(sock, chunk, to_read, 0);
        
        snprintf(debug, sizeof(debug), "[DEBUG] recv returned %zd bytes, to_read=%zu, received=%zu/%zu\n", 
                 n, to_read, received, file_size);
        write(STDOUT_FILENO, debug, strlen(debug));
        
        if (n <= 0) {
            error = 1;
            break;
        }
        ssize_t written = write(out_fd, chunk, n);
        if (written != n) {
            error = 1;
            break;
        }
        received += n;
    }
    close(out_fd);
    
    snprintf(debug, sizeof(debug), "[DEBUG] Download loop finished: error=%d, received=%zu, file_size=%zu\n", 
             error, received, file_size);
    write(STDOUT_FILENO, debug, strlen(debug));
    
    if (error || received != file_size) {
        unlink(output_path);
        char err[128];
        snprintf(err, sizeof(err), "Eroare la descarcare: primiti %zu din %zu bytes", received, file_size);
        write(STDERR_FILENO, err, strlen(err));
        write(STDERR_FILENO, "\n", 1);
    } else {
        char buf[1024];
        snprintf(buf, sizeof(buf), "\n=== DOWNLOAD COMPLET ===\nFisier salvat: %s (%zu bytes)\n", output_path, file_size);
        write(STDOUT_FILENO, buf, strlen(buf));
    }
    
    free(filename);
    snprintf(debug, sizeof(debug), "[DEBUG] download_task_result finished\n");
    write(STDOUT_FILENO, debug, strlen(debug));
}

int parse_points_from_args(char *line, pointMsgType **points) {
    pointMsgType *temp = malloc(sizeof(pointMsgType) * MAX_POINTS);
    if (!temp) return -1;
    
    int point_count = 0;
    char *token = strtok(line, " ");
    
    while (token != NULL && point_count < MAX_POINTS) {
        char *comma = strchr(token, ',');
        if (comma) {
            *comma = '\0';
            double lat = atof(token);
            double lon = atof(comma + 1);
            temp[point_count].lat = lat;
            temp[point_count].lon = lon;
            point_count++;
        }
        token = strtok(NULL, " ");
    }
    
    if (point_count == 0) {
        free(temp);
        return -1;
    }
    
    *points = temp;
    return point_count;
}

int upload_raw_file(const char *filename, const char *bbox, double epsilon,
                    int show_segments, int dist_idx1, int dist_idx2) {
    consume_async_notifications(sock);
    char dbg[256];
    
    int fd = open(filename, O_RDONLY);
    if (fd < 0) {
        write(STDERR_FILENO, "Eroare: nu se poate deschide fisierul\n", 38);
        return -1;
    }
    
    off_t file_size = lseek(fd, 0, SEEK_END);
    lseek(fd, 0, SEEK_SET);
    
    snprintf(dbg, sizeof(dbg), "[CLIENT] File: %s, size: %ld bytes\n", filename, (long)file_size);
    write(STDOUT_FILENO, dbg, strlen(dbg));
    
    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_UPLOAD_FILE;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    write(STDOUT_FILENO, "[CLIENT] Sending filename...\n", 28);
    
    char fname[256];
    strncpy(fname, filename, sizeof(fname)-1);
    writeSingleString(sock, h, fname);
    
    write(STDOUT_FILENO, "[CLIENT] Sending file size...\n", 29);
    writeSingleInt(sock, h, (int)file_size);
    
    write(STDOUT_FILENO, "[CLIENT] Sending GEO params...\n", 30);
    
    char bbox_str[128] = "";
    if (bbox) snprintf(bbox_str, sizeof(bbox_str), "%s", bbox);
    writeSingleString(sock, h, bbox_str);
    
    char epsilon_str[32] = "";
    if (epsilon > 0) snprintf(epsilon_str, sizeof(epsilon_str), "%.6f", epsilon);
    writeSingleString(sock, h, epsilon_str);
    
    char segments_str[8] = "";
    snprintf(segments_str, sizeof(segments_str), "%d", show_segments);
    writeSingleString(sock, h, segments_str);
    
    char dist1_str[16] = "", dist2_str[16] = "";
    snprintf(dist1_str, sizeof(dist1_str), "%d", dist_idx1);
    snprintf(dist2_str, sizeof(dist2_str), "%d", dist_idx2);
    writeSingleString(sock, h, dist1_str);
    writeSingleString(sock, h, dist2_str);
    
    write(STDOUT_FILENO, "[CLIENT] GEO params sent, starting file transfer...\n", 50);
    
    char chunk[8192];
    ssize_t bytes;
    off_t total_sent = 0;
    int chunk_num = 0;
    
    while ((bytes = read(fd, chunk, sizeof(chunk))) > 0) {
        snprintf(dbg, sizeof(dbg), "[CLIENT] Sending chunk %d, size: %ld bytes, total sent: %ld/%ld\n", 
                 chunk_num++, (long)bytes, (long)total_sent, (long)file_size);
        write(STDOUT_FILENO, dbg, strlen(dbg));
        
        ssize_t sent = send(sock, chunk, bytes, 0);
        if (sent != bytes) {
            close(fd);
            write(STDERR_FILENO, "Eroare la trimiterea datelor\n", 29);
            return -1;
        }
        total_sent += sent;
    }
    close(fd);
    
    snprintf(dbg, sizeof(dbg), "[CLIENT] File transfer complete, total sent: %ld/%ld bytes\n", 
             (long)total_sent, (long)file_size);
    write(STDOUT_FILENO, dbg, strlen(dbg));
    
    if (total_sent != file_size) {
        write(STDERR_FILENO, "Eroare: dimensiune trimisa incorecta\n", 37);
        return -1;
    }
    (void)sent_req;
    write(STDOUT_FILENO, "[CLIENT] Waiting for task_id from server...\n", 43);
    
    int task_id = -1;
    int retries = 0;
    while (task_id == -1 && retries < 50) {
        retries++;
        
        msgHeaderType h;
        if (peekMsgHeader(sock, &h) != 0) {
            struct timespec ts = {0, 50000000};
            nanosleep(&ts, NULL);
            continue;
        }
        
        if (h.opID == OPR_ASYNC_NOTIFY) {
            char header[16];
            ssize_t n = recv(sock, header, 16, 0);
            if (n != 16) {
                struct timespec ts = {0, 50000000};
                nanosleep(&ts, NULL);
                continue;
            }
            
            char len_buf[4];
            n = recv(sock, len_buf, 4, 0);
            if (n != 4) {
                struct timespec ts = {0, 50000000};
                nanosleep(&ts, NULL);
                continue;
            }
            
            int str_len = ntohl(*(int*)len_buf);
            if (str_len <= 0 || str_len > 256) {
                struct timespec ts = {0, 50000000};
                nanosleep(&ts, NULL);
                continue;
            }
            
            char *str = malloc(str_len + 1);
            if (!str) {
                struct timespec ts = {0, 50000000};
                nanosleep(&ts, NULL);
                continue;
            }
            
            n = recv(sock, str, str_len, 0);
            if (n == str_len) {
                str[str_len] = '\0';
                int notif_task_id = atoi(str);
                char msg[256];
                if (notif_task_id > 0) {
                    snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed. Use 'result %d' to get results.\n", notif_task_id, notif_task_id);
                    write(STDOUT_FILENO, msg, strlen(msg));
                }
            }
            free(str);
            struct timespec ts = {0, 50000000};
            nanosleep(&ts, NULL);
            continue;
        }
        
        if (h.opID == OPR_UPLOAD_FILE) {
            msgIntType task_id_msg;
            int recv_req;
            readSingleInt(sock, &task_id_msg, &recv_req);
            task_id = task_id_msg.msg;
            break;
        }
        
        char dump[1024];
        ssize_t n = recv(sock, dump, (h.msgSize > 1024) ? 1024 : h.msgSize, 0);
        if (n <= 0) {
            struct timespec ts = {0, 50000000};
            nanosleep(&ts, NULL);
        }
    }
    
    if (task_id == -1) {
        write(STDERR_FILENO, "Eroare: timeout la așteptarea task_id\n", 38);
        return -1;
    }
    
    if (task_id == 0) {
        write(STDOUT_FILENO, "\n[INFO] File uploaded successfully. Waiting for async notification...\n", 65);
        
        int notified = 0;
        int wait_ms = 0;
        while (!notified && wait_ms < 5000) {
            struct timeval tv = {0, 1000000};
            fd_set fds;
            FD_ZERO(&fds);
            FD_SET(sock, &fds);
            
            if (select(sock + 1, &fds, NULL, NULL, &tv) > 0) {
                msgHeaderType h;
                if (peekMsgHeader(sock, &h) == 0 && h.opID == OPR_ASYNC_NOTIFY) {
                    char header[16];
                    recv(sock, header, 16, 0);
                    char len_buf[4];
                    recv(sock, len_buf, 4, 0);
                    int str_len = ntohl(*(int*)len_buf);
                    if (str_len > 0 && str_len <= 256) {
                        char *str = malloc(str_len + 1);
                        if (str) {
                            recv(sock, str, str_len, 0);
                            str[str_len] = '\0';
                            int tid = atoi(str);
                            char msg[256];
                            snprintf(msg, sizeof(msg), "\n[ASYNC] Task %d completed. Use 'result %d' to get results.\n", tid, tid);
                            write(STDOUT_FILENO, msg, strlen(msg));
                            free(str);
                            notified = 1;
                        }
                    }
                }
            }
            wait_ms += 100;
        }
        
        if (!notified) {
            write(STDOUT_FILENO, "[WARN] No async notification received within timeout\n", 52);
        }
        
        return 0;
    }
    
    snprintf(dbg, sizeof(dbg), "[CLIENT] Received task_id: %d\n", task_id);
    write(STDOUT_FILENO, dbg, strlen(dbg));
    
    char buf[256];
    snprintf(buf, sizeof(buf), "\n=== UPLOAD FILE INITIAT ===\nTask ID: %d\n", task_id);
    write(STDOUT_FILENO, buf, strlen(buf));
    write(STDOUT_FILENO, "Folositi 'status <id>' si 'result <id>' pentru a verifica\n", 57);
    
    return task_id;
}

void shell_loop(void) {
    char line[CLIENT_MAX_INPUT];
    
    while (1) {
        consume_async_notifications(sock);
        print_prompt();
        
        if (read_line(STDIN_FILENO, line, sizeof(line)) <= 0) break;
        trim(line);
        if (!*line) continue;
        
        if (strcmp(line, "exit") == 0 || strcmp(line, "quit") == 0) {
            msgHeaderType h;
            h.clientID = session_id;
            h.opID = OPR_BYE;
            h.requestID = get_next_request_id();
            writeSingleInt(sock, h, 0);
            close(sock);
            break;
        }
        else if (strcmp(line, "help") == 0) {
            print_usage();
            continue;
        }
        else if (strncmp(line, "status", 6) == 0) {
            char *cmd = strdup(line);
            char *args[10];
            int argc = 0;
            char *token = strtok(cmd, " ");
            while (token && argc < 10) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            if (argc == 2) {
                int task_id = atoi(args[1]);
                check_task_status(task_id);
            } else {
                write(STDERR_FILENO, "Folosire: status <task_id>\n", 27);
            }
            free(cmd);
        }
        else if (strncmp(line, "result", 6) == 0) {
            char *cmd = strdup(line);
            char *args[10];
            int argc = 0;
            char *token = strtok(cmd, " ");
            while (token && argc < 10) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            if (argc == 2) {
                int task_id = atoi(args[1]);
                get_task_result(task_id);
            } else {
                write(STDERR_FILENO, "Folosire: result <task_id>\n", 27);
            }
            free(cmd);
        }
        else if (strncmp(line, "cancel", 6) == 0) {
            char *cmd = strdup(line);
            char *args[10];
            int argc = 0;
            char *token = strtok(cmd, " ");
            while (token && argc < 10) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            if (argc == 2) {
                int task_id = atoi(args[1]);
                cancel_task_client(task_id);
            } else {
                write(STDERR_FILENO, "Folosire: cancel <task_id>\n", 27);
            }
            free(cmd);
        }
        else if (strncmp(line, "download", 8) == 0) {
            char *cmd = strdup(line);
            char *args[10];
            int argc = 0;
            char *token = strtok(cmd, " ");
            while (token && argc < 10) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            if (argc == 2) {
                int task_id = atoi(args[1]);
                download_task_result(task_id);
            } else {
                write(STDERR_FILENO, "Folosire: download <task_id>\n", 29);
            }
            free(cmd);
        }
        else if (strncmp(line, "upload", 6) == 0 && strncmp(line, "upload_raw", 10) != 0) {
            char *cmd = strdup(line);
            char *args[20];
            int argc = 0;
            char *token = strtok(cmd, " ");
            
            while (token && argc < 20) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            
            char *bbox = NULL;
            double epsilon = -1;
            int show_segments = 0;
            int dist_idx1 = 0, dist_idx2 = 0;
            char *filename = NULL;
            
            for (int i = 1; i < argc; i++) {
                if (strcmp(args[i], "--bbox") == 0 && i + 1 < argc) {
                    bbox = args[++i];
                } else if (strcmp(args[i], "--simplify") == 0 && i + 1 < argc) {
                    epsilon = atof(args[++i]);
                } else if (strcmp(args[i], "--segments") == 0) {
                    show_segments = 1;
                } else if (strcmp(args[i], "--distance") == 0 && i + 1 < argc) {
                    char *idx = args[++i];
                    sscanf(idx, "%d,%d", &dist_idx1, &dist_idx2);
                } else {
                    filename = args[i];
                }
            }
            
            if (filename) {
                upload_geo_file(filename, bbox, epsilon, show_segments, dist_idx1, dist_idx2);
            } else {
                write(STDERR_FILENO, "Specificati fisierul!\n", 22);
            }
            free(cmd);
        }
        else if (strncmp(line, "upload_raw", 10) == 0) {
            char *cmd = strdup(line);
            char *args[20];
            int argc = 0;
            char *token = strtok(cmd, " ");
            
            while (token && argc < 20) {
                args[argc++] = token;
                token = strtok(NULL, " ");
            }
            
            char *bbox = NULL;
            double epsilon = -1;
            int show_segments = 0;
            int dist_idx1 = 0, dist_idx2 = 0;
            char *filename = NULL;
            
            for (int i = 1; i < argc; i++) {
                if (strcmp(args[i], "--bbox") == 0 && i + 1 < argc) {
                    bbox = args[++i];
                } else if (strcmp(args[i], "--simplify") == 0 && i + 1 < argc) {
                    epsilon = atof(args[++i]);
                } else if (strcmp(args[i], "--segments") == 0) {
                    show_segments = 1;
                } else if (strcmp(args[i], "--distance") == 0 && i + 1 < argc) {
                    char *idx = args[++i];
                    sscanf(idx, "%d,%d", &dist_idx1, &dist_idx2);
                } else {
                    filename = args[i];
                }
            }
            
            if (filename) {
                upload_raw_file(filename, bbox, epsilon, show_segments, dist_idx1, dist_idx2);
            } else {
                write(STDERR_FILENO, "Specificati fisierul!\n", 22);
            }
            free(cmd);
        }
        else {
            pointMsgType *points = NULL;
            int point_count = parse_points_from_args(line, &points);
            
            if (point_count <= 0) {
                char err[] = "Comanda necunoscuta. Folositi 'help' pentru ajutor.\n";
                write(STDERR_FILENO, err, strlen(err));
                continue;
            }
            
            char buf[64];
            snprintf(buf, sizeof(buf), "Au fost citite %d puncte\n", point_count);
            write(STDOUT_FILENO, buf, strlen(buf));
            
            send_points_to_server(points, point_count, "manual_input", NULL, -1, 0, 0, 0);
            free(points);
        }
    }
}

void print_menu(void) {
    char menu[] = "\n=== CLIENT GEOSPATIAL ===\n"
                  "1. Autentificare\n"
                  "2. Creare cont nou\n"
                  "3. Iesire\n"
                  "Alege: ";
    write(STDOUT_FILENO, menu, strlen(menu));
}

void print_instructions(void) {
    char instructions[] = 
        "\n=== CLIENT GEOSPAȚIAL ===\n"
        "Utilizare: ./clients/inetclient [server_ip] [port]\n"
        "  server_ip - adresa IP a serverului (implicit: 127.0.0.1)\n"
        "  port      - portul serverului (implicit: 18081)\n"
        "\nExemple:\n"
        "  ./clients/inetclient               # Conectare la localhost:18081\n"
        "  ./clients/inetclient 192.168.1.100 # Conectare la 192.168.1.100:18081\n"
        "  ./clients/inetclient 10.0.0.1 8080 # Conectare la 10.0.0.1:8080\n\n";
    write(STDOUT_FILENO, instructions, strlen(instructions));
}

/* ======================== INTERFATA VIZUALA GTK ======================== */

static GtkWidget *g_user_entry = NULL;
static GtkWidget *g_pass_entry = NULL;
static GtkWidget *g_file_entry = NULL;
static GtkWidget *g_task_entry = NULL;
static GtkTextBuffer *g_output_buffer = NULL;
static GtkWidget *g_status_label = NULL;

// --- NOILE WIDGET-URI PENTRU OPTIUNI DE PROCESARE ---
static GtkWidget *g_bbox_entry = NULL;
static GtkWidget *g_epsilon_entry = NULL;
static GtkWidget *g_segments_check = NULL;
static GtkWidget *g_idx1_entry = NULL;
static GtkWidget *g_idx2_entry = NULL;
// ----------------------------------------------------

static pthread_mutex_t gtk_network_mutex = PTHREAD_MUTEX_INITIALIZER;

static GtkWidget *all_buttons[10];
static int num_buttons = 0;

static void register_button(GtkWidget *btn) {
    if (num_buttons < 10) {
        all_buttons[num_buttons++] = btn;
    }
}

static void set_buttons_sensitive(gboolean sensitive) {
    for (int i = 0; i < num_buttons; i++) {
        if (all_buttons[i]) {
            gtk_widget_set_sensitive(all_buttons[i], sensitive);
        }
    }
    while (gtk_events_pending()) gtk_main_iteration();
}

static void gui_append(const char *text) {
    if (!g_output_buffer) return;
    GtkTextIter end;
    gtk_text_buffer_get_end_iter(g_output_buffer, &end);
    gtk_text_buffer_insert(g_output_buffer, &end, text, -1);
    gtk_text_buffer_insert(g_output_buffer, &end, "\n", -1);
}

static void gui_appendf(const char *fmt, ...) {
    char buf[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    gui_append(buf);
}

static void gui_clear_output(void) {
    if (g_output_buffer) {
        gtk_text_buffer_set_text(g_output_buffer, "", -1);
    }
}

static void gui_set_status(const char *text) {
    if (g_status_label) {
        gtk_label_set_text(GTK_LABEL(g_status_label), text);
    }
}

static int gui_login_values(const char *user, const char *pass) {
    msgHeaderType h;
    h.clientID = 0;
    h.opID = OPR_LOGIN;
    h.requestID = get_next_request_id();

    int sent_req = h.requestID;
    char u[64], p[64];

    snprintf(u, sizeof(u), "%s", user);
    snprintf(p, sizeof(p), "%s", pass);

    writeSingleString(sock, h, u);
    writeSingleString(sock, h, p);

    msgIntType m;
    int recv_req = -1;
    if (readSingleInt(sock, &m, &recv_req) < 0) {
        gui_append("Eroare: serverul nu a raspuns la login.");
        return 0;
    }

    if (recv_req != sent_req) {
        gui_appendf("Warning: request_id mismatch la login. Sent %d, got %d", sent_req, recv_req);
    }

    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        current_user[sizeof(current_user) - 1] = '\0';

        gui_appendf("Autentificare reusita! User: %s | Session ID: %d", current_user, session_id);
        gui_set_status("Autentificat");
        return 1;
    }

    gui_append("Autentificare esuata!");
    gui_set_status("Neautentificat");
    return 0;
}

static int gui_register_values(const char *user, const char *pass) {
    msgHeaderType h;
    h.clientID = 0;
    h.opID = OPR_REGISTER;
    h.requestID = get_next_request_id();

    int sent_req = h.requestID;
    char u[64], p[64];

    snprintf(u, sizeof(u), "%s", user);
    snprintf(p, sizeof(p), "%s", pass);

    writeSingleString(sock, h, u);
    writeSingleString(sock, h, p);

    msgIntType m;
    int recv_req = -1;
    if (readSingleInt(sock, &m, &recv_req) < 0) {
        gui_append("Eroare: serverul nu a raspuns la register.");
        return 0;
    }

    if (recv_req != sent_req) {
        gui_appendf("Warning: request_id mismatch la register. Sent %d, got %d", sent_req, recv_req);
    }

    if (m.msg > 0) {
        session_id = m.msg;
        strncpy(current_user, user, sizeof(current_user) - 1);
        current_user[sizeof(current_user) - 1] = '\0';

        gui_appendf("Cont creat cu succes! User: %s | Session ID: %d", current_user, session_id);
        gui_set_status("Autentificat");
        return 1;
    }

    gui_append("Eroare la creare cont!");
    return 0;
}

static void gui_check_task_status(int task_id) {
    if (session_id <= 0) {
        gui_append("Eroare: trebuie sa fii autentificat.");
        return;
    }

    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_CHECK_TASK;
    h.requestID = get_next_request_id();

    int sent_req = h.requestID;
    writeSingleInt(sock, h, task_id);

    int recv_req = -1;
    char *status = read_single_string(sock, &recv_req);
    if (status) {
        if (recv_req != sent_req) {
            gui_appendf("Warning: request_id mismatch. Sent %d, got %d", sent_req, recv_req);
        }
        gui_appendf("Status task %d:\n%s", task_id, status);
        free(status);
    } else {
        gui_append("Eroare la verificarea statusului task-ului.");
    }
}

static void gui_get_task_result(int task_id) {
    if (session_id <= 0) {
        gui_append("Eroare: trebuie sa fii autentificat.");
        return;
    }

    msgHeaderType h;
    h.clientID = session_id;
    h.opID = OPR_GET_RESULT;
    h.requestID = get_next_request_id();

    int sent_req = h.requestID;
    writeSingleInt(sock, h, task_id);

    int recv_req1 = -1, recv_req2 = -1, recv_req3 = -1;
    char *total_dist_str = read_single_string(sock, &recv_req1);
    char *point_cnt_resp = read_single_string(sock, &recv_req2);
    char *seg_cnt_str = read_single_string(sock, &recv_req3);

    if (!total_dist_str || !point_cnt_resp || !seg_cnt_str) {
        gui_append("Eroare la primirea rezultatelor.");
        if (total_dist_str) free(total_dist_str);
        if (point_cnt_resp) free(point_cnt_resp);
        if (seg_cnt_str) free(seg_cnt_str);
        return;
    }

    if (recv_req1 != sent_req || recv_req2 != sent_req || recv_req3 != sent_req) {
        gui_append("Warning: request_id mismatch in result.");
    }

    if (strcmp(total_dist_str, "ERROR: result not ready or task not found") == 0) {
        gui_append(total_dist_str);
        free(total_dist_str);
        free(point_cnt_resp);
        free(seg_cnt_str);
        return;
    }

    double total_distance = atof(total_dist_str);
    int point_count_resp = atoi(point_cnt_resp);
    int segment_count = atoi(seg_cnt_str);

    free(total_dist_str);
    free(point_cnt_resp);
    free(seg_cnt_str);

    double *segment_distances = NULL;
    if (segment_count > 0 && segment_count < 10000) {
        segment_distances = malloc(sizeof(double) * (size_t)segment_count);
        if (segment_distances) {
            for (int i = 0; i < segment_count; i++) {
                int recv_req = -1;
                char *seg_str = read_single_string(sock, &recv_req);
                if (seg_str) {
                    segment_distances[i] = atof(seg_str);
                    free(seg_str);
                } else {
                    segment_distances[i] = 0.0;
                }
            }
        }
    }

    int recv_req_dir = -1, recv_req_route = -1, recv_req_has = -1, recv_req_show = -1;
    char *direct_dist_str = read_single_string(sock, &recv_req_dir);
    char *route_dist_str = read_single_string(sock, &recv_req_route);
    char *has_req_str = read_single_string(sock, &recv_req_has);
    char *show_seg_resp = read_single_string(sock, &recv_req_show);

    double direct_distance = direct_dist_str ? atof(direct_dist_str) : 0.0;
    double route_distance = route_dist_str ? atof(route_dist_str) : 0.0;
    int has_distance_request = has_req_str ? atoi(has_req_str) : 0;
    int show_segments_resp = show_seg_resp ? atoi(show_seg_resp) : 0;

    free(direct_dist_str);
    free(route_dist_str);
    free(has_req_str);
    free(show_seg_resp);

    gui_appendf("=== REZULTATE DE LA SERVER (Task %d) ===", task_id);
    gui_appendf("Puncte: %d", point_count_resp);
    gui_appendf("Distanta totala: %.2f km", total_distance);

    if (show_segments_resp && segment_count > 0 && segment_distances) {
        gui_append("=== DISTANTE PE SEGMENTE ===");
        double total = 0.0;
        for (int i = 0; i < segment_count; i++) {
            total += segment_distances[i];
            double pct = (total > 0) ? (segment_distances[i] / total) * 100 : 0;
            gui_appendf("Segment %d-%d: %.2f km (%.1f%%)", i + 1, i + 2, segment_distances[i], pct);
        }
    }

    if (has_distance_request) {
        gui_append("=== DISTANTA INTRE PUNCTE ===");
        gui_appendf("Distanta directa: %.2f km", direct_distance);
        gui_appendf("Distanta pe traseu: %.2f km", route_distance);
    }

    if (segment_distances) free(segment_distances);
}

// --- NOUA FUNCTIE: gui_upload_geo_file ---
// Aceasta parseaza fisierul local si trimite punctele prin OPR_UPLOAD_GEO,
// asigurand ca parametrii (BBox, Epsilon, Segmente) sunt salvati corect pe server.
static int gui_upload_geo_file(const char *filename, const char *bbox, double epsilon,
                               int show_segments, int dist_idx1, int dist_idx2) {
    if (session_id <= 0) {
        gui_append("Eroare: trebuie sa fii autentificat.");
        return -1;
    }

    int point_count = 0;
    pointMsgType *points = NULL;
    
    const char *ext = strrchr(filename, '.');
    if (ext) {
        if (strcmp(ext, ".gpx") == 0 || strcmp(ext, ".GPX") == 0) {
            point_count = parse_gpx(filename, &points);
        } else if (strcmp(ext, ".geojson") == 0 || strcmp(ext, ".json") == 0) {
            point_count = parse_geojson(filename, &points);
        } else {
            point_count = parse_csv(filename, &points);
        }
    } else {
        point_count = parse_csv(filename, &points);
    }
    
    if (point_count <= 0) {
        gui_appendf("Eroare: nu s-au putut citi punctele din %s", filename);
        return -1;
    }
    
    gui_appendf("Au fost citite %d puncte din %s", point_count, filename);

    msgHeaderType h;
    char bbox_str[128] = "";
    char epsilon_str[32] = "";
    char segments_str[8] = "";
    char dist1_str[16] = "", dist2_str[16] = "";
    
    h.clientID = session_id;
    h.opID = OPR_UPLOAD_GEO;
    h.requestID = get_next_request_id();
    int sent_req = h.requestID;
    
    char fname[256];
    strncpy(fname, filename, sizeof(fname) - 1);
    fname[sizeof(fname)-1] = '\0';
    writeSingleString(sock, h, fname);
    
    char point_cnt_str[32];
    snprintf(point_cnt_str, sizeof(point_cnt_str), "%d", point_count);
    writeSingleString(sock, h, point_cnt_str);
    
    if (bbox) snprintf(bbox_str, sizeof(bbox_str), "%s", bbox);
    writeSingleString(sock, h, bbox_str);
    
    if (epsilon > 0) snprintf(epsilon_str, sizeof(epsilon_str), "%.6f", epsilon);
    writeSingleString(sock, h, epsilon_str);
    
    snprintf(segments_str, sizeof(segments_str), "%d", show_segments);
    writeSingleString(sock, h, segments_str);
    
    snprintf(dist1_str, sizeof(dist1_str), "%d", dist_idx1);
    snprintf(dist2_str, sizeof(dist2_str), "%d", dist_idx2);
    writeSingleString(sock, h, dist1_str);
    writeSingleString(sock, h, dist2_str);
    
    for (int i = 0; i < point_count; i++) {
        char coord_str[64];
        snprintf(coord_str, sizeof(coord_str), "%.6f,%.6f", points[i].lat, points[i].lon);
        writeSingleString(sock, h, coord_str);
    }
    
    gui_appendf("Am trimis %d puncte. Aștept Task ID...", point_count);
    
    msgIntType task_id_msg;
    int recv_req;
    if (readSingleInt(sock, &task_id_msg, &recv_req) < 0) {
        gui_append("Eroare la primirea Task ID-ului.");
        free(points);
        return -1;
    }
    
    if (recv_req != sent_req) {
        gui_appendf("Warning: request_id mismatch! Sent %d, got %d", sent_req, recv_req);
    }
    
    int task_id = task_id_msg.msg;
    
    gui_appendf("=== UPLOAD INITIAT ===");
    gui_appendf("Task ID: %d", task_id);
    gui_append("Folositi 'Status task' pentru a verifica progresul");
    gui_append("Folositi 'Result task' pentru a obtine rezultatele cand task-ul este finalizat");
    
    free(points);
    return task_id;
}

static int gui_get_task_id(void) {
    const char *txt = gtk_entry_get_text(GTK_ENTRY(g_task_entry));
    int task_id = atoi(txt);
    if (task_id <= 0) {
        gui_append("Eroare: introdu un Task ID valid, de exemplu 1.");
        return -1;
    }
    return task_id;
}

static void on_login_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    const char *user = gtk_entry_get_text(GTK_ENTRY(g_user_entry));
    const char *pass = gtk_entry_get_text(GTK_ENTRY(g_pass_entry));

    if (!user || !*user || !pass || !*pass) {
        gui_append("Completeaza utilizatorul si parola.");
    } else {
        gui_login_values(user, pass);
    }

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_register_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    const char *user = gtk_entry_get_text(GTK_ENTRY(g_user_entry));
    const char *pass = gtk_entry_get_text(GTK_ENTRY(g_pass_entry));

    if (!user || !*user || !pass || !*pass) {
        gui_append("Completeaza utilizatorul si parola.");
    } else {
        gui_register_values(user, pass);
    }

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_upload_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    const char *file = gtk_entry_get_text(GTK_ENTRY(g_file_entry));

    if (!file || !*file) {
        gui_append("Introdu numele fisierului, ex: test.geojson");
    } else {
        const char *bbox_text = gtk_entry_get_text(GTK_ENTRY(g_bbox_entry));
        const char *eps_text = gtk_entry_get_text(GTK_ENTRY(g_epsilon_entry));
        gboolean seg_checked = gtk_toggle_button_get_active(GTK_TOGGLE_BUTTON(g_segments_check));
        const char *idx1_text = gtk_entry_get_text(GTK_ENTRY(g_idx1_entry));
        const char *idx2_text = gtk_entry_get_text(GTK_ENTRY(g_idx2_entry));

        double epsilon = -1.0;
        if (eps_text && *eps_text) {
            epsilon = atof(eps_text);
        }

        int dist_idx1 = 0, dist_idx2 = 0;
        if (idx1_text && *idx1_text) dist_idx1 = atoi(idx1_text);
        if (idx2_text && *idx2_text) dist_idx2 = atoi(idx2_text);

        // FOLOSIM gui_upload_geo_file pentru a asigura trimiterea corecta a parametrilor
        gui_upload_geo_file(file, bbox_text, epsilon, seg_checked ? 1 : 0, dist_idx1, dist_idx2);
    }

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_status_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    int task_id = gui_get_task_id();
    if (task_id > 0) gui_check_task_status(task_id);

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_result_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    int task_id = gui_get_task_id();
    if (task_id > 0) gui_get_task_result(task_id);

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_download_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    pthread_mutex_lock(&gtk_network_mutex);
    set_buttons_sensitive(FALSE);

    int task_id = gui_get_task_id();
    if (task_id > 0) {
        gui_appendf("Pornesc download pentru task %d...", task_id);
        download_task_result(task_id);
        gui_append("Daca descarcarea a reusit, fisierul este in directorul download/.");
    }

    set_buttons_sensitive(TRUE);
    pthread_mutex_unlock(&gtk_network_mutex);
}

static void on_help_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    gui_append(
        "Comenzi disponibile:\n"
        "- Login / Register cu utilizator si parola\n"
        "- Upload: introdu fisier si bifeaza optiile de procesare\n"
        "  (BBox, Epsilon Douglas-Peucker, Segmente, Indici distanta)\n"
        "- Status/Result/Download: introdu Task ID, ex: 1\n"
        "- Serverul ruleaza pe portul 18081\n"
        "- Pentru Wireshark: tcp.port == 18081"
    );
}

static void on_clear_clicked(GtkButton *button, gpointer user_data) {
    (void)button;
    (void)user_data;
    gui_clear_output();
}

static void on_window_destroy(GtkWidget *widget, gpointer user_data) {
    (void)widget;
    (void)user_data;

    if (sock >= 0) {
        if (session_id > 0) {
            msgHeaderType h;
            h.clientID = session_id;
            h.opID = OPR_BYE;
            h.requestID = get_next_request_id();
            writeSingleInt(sock, h, 0);
        }
        close(sock);
        sock = -1;
    }

    gtk_main_quit();
}

static GtkWidget *make_labeled_entry(GtkGrid *grid, const char *label_text, int row, gboolean password) {
    GtkWidget *label = gtk_label_new(label_text);
    GtkWidget *entry = gtk_entry_new();

    gtk_widget_set_halign(label, GTK_ALIGN_START);
    gtk_grid_attach(GTK_GRID(grid), label, 0, row, 1, 1);
    gtk_grid_attach(GTK_GRID(grid), entry, 1, row, 2, 1);

    if (password) {
        gtk_entry_set_visibility(GTK_ENTRY(entry), FALSE);
        gtk_entry_set_invisible_char(GTK_ENTRY(entry), '*');
    }

    return entry;
}

static void activate_gui(GtkApplication *app, gpointer user_data) {
    (void)user_data;

    GtkWidget *window = gtk_application_window_new(app);
    gtk_window_set_title(GTK_WINDOW(window), "GeoDS Client GTK");
    gtk_window_set_default_size(GTK_WINDOW(window), 1000, 750);
    g_signal_connect(window, "destroy", G_CALLBACK(on_window_destroy), NULL);

    GtkWidget *main_box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 8);
    gtk_container_set_border_width(GTK_CONTAINER(main_box), 10);
    gtk_container_add(GTK_CONTAINER(window), main_box);

    GtkWidget *title = gtk_label_new("GeoDS Client - Interfata vizuala GTK");
    gtk_widget_set_halign(title, GTK_ALIGN_START);
    gtk_box_pack_start(GTK_BOX(main_box), title, FALSE, FALSE, 0);

    g_status_label = gtk_label_new("Neconectat");
    gtk_widget_set_halign(g_status_label, GTK_ALIGN_START);
    gtk_box_pack_start(GTK_BOX(main_box), g_status_label, FALSE, FALSE, 0);

    GtkWidget *content = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
    gtk_box_pack_start(GTK_BOX(main_box), content, TRUE, TRUE, 0);

    GtkWidget *left_frame = gtk_frame_new("Control client & Optiuni procesare");
    gtk_box_pack_start(GTK_BOX(content), left_frame, FALSE, FALSE, 0);

    GtkWidget *grid = gtk_grid_new();
    gtk_grid_set_row_spacing(GTK_GRID(grid), 8);
    gtk_grid_set_column_spacing(GTK_GRID(grid), 8);
    gtk_container_set_border_width(GTK_CONTAINER(grid), 10);
    gtk_container_add(GTK_CONTAINER(left_frame), grid);

    g_user_entry = make_labeled_entry(GTK_GRID(grid), "Utilizator:", 0, FALSE);
    g_pass_entry = make_labeled_entry(GTK_GRID(grid), "Parola:", 1, TRUE);

    GtkWidget *login_btn = gtk_button_new_with_label("Login");
    GtkWidget *register_btn = gtk_button_new_with_label("Register");
    gtk_grid_attach(GTK_GRID(grid), login_btn, 0, 2, 1, 1);
    gtk_grid_attach(GTK_GRID(grid), register_btn, 1, 2, 2, 1);

    g_file_entry = make_labeled_entry(GTK_GRID(grid), "Fisier:", 3, FALSE);
    gtk_entry_set_text(GTK_ENTRY(g_file_entry), "test.geojson");

    // Row 4: Bounding Box
    GtkWidget *bbox_label = gtk_label_new("BBox (min_lat,max_lat,min_lon,max_lon):");
    gtk_widget_set_halign(bbox_label, GTK_ALIGN_START);
    g_bbox_entry = gtk_entry_new();
    gtk_grid_attach(GTK_GRID(grid), bbox_label, 0, 4, 1, 1);
    gtk_grid_attach(GTK_GRID(grid), g_bbox_entry, 1, 4, 2, 1);

    // Row 5: Epsilon (Simplificare Douglas-Peucker)
    GtkWidget *eps_label = gtk_label_new("Epsilon (simplificare traseu):");
    gtk_widget_set_halign(eps_label, GTK_ALIGN_START);
    g_epsilon_entry = gtk_entry_new();
    gtk_grid_attach(GTK_GRID(grid), eps_label, 0, 5, 1, 1);
    gtk_grid_attach(GTK_GRID(grid), g_epsilon_entry, 1, 5, 2, 1);

    // Row 6: Checkbox pentru segmente
    g_segments_check = gtk_check_button_new_with_label("Afișare distanțe pe segmente");
    gtk_grid_attach(GTK_GRID(grid), g_segments_check, 0, 6, 3, 1);

    // Row 7: Indici pentru distanta intre puncte
    GtkWidget *idx_label = gtk_label_new("Indici distanță (idx1, idx2):");
    gtk_widget_set_halign(idx_label, GTK_ALIGN_START);
    GtkWidget *idx_box = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 5);
    g_idx1_entry = gtk_entry_new();
    gtk_entry_set_width_chars(GTK_ENTRY(g_idx1_entry), 5);
    g_idx2_entry = gtk_entry_new();
    gtk_entry_set_width_chars(GTK_ENTRY(g_idx2_entry), 5);
    gtk_box_pack_start(GTK_BOX(idx_box), g_idx1_entry, FALSE, FALSE, 0);
    gtk_box_pack_start(GTK_BOX(idx_box), g_idx2_entry, FALSE, FALSE, 0);
    gtk_grid_attach(GTK_GRID(grid), idx_label, 0, 7, 1, 1);
    gtk_grid_attach(GTK_GRID(grid), idx_box, 1, 7, 2, 1);

    g_task_entry = make_labeled_entry(GTK_GRID(grid), "Task ID:", 8, FALSE);
    gtk_entry_set_text(GTK_ENTRY(g_task_entry), "1");

    GtkWidget *upload_btn = gtk_button_new_with_label("Upload fisier");
    GtkWidget *status_btn = gtk_button_new_with_label("Status task");
    GtkWidget *result_btn = gtk_button_new_with_label("Result task");
    GtkWidget *download_btn = gtk_button_new_with_label("Download task");
    GtkWidget *help_btn = gtk_button_new_with_label("Help");
    GtkWidget *clear_btn = gtk_button_new_with_label("Curata output");

    gtk_grid_attach(GTK_GRID(grid), upload_btn, 0, 9, 3, 1);
    gtk_grid_attach(GTK_GRID(grid), status_btn, 0, 10, 3, 1);
    gtk_grid_attach(GTK_GRID(grid), result_btn, 0, 11, 3, 1);
    gtk_grid_attach(GTK_GRID(grid), download_btn, 0, 12, 3, 1);
    gtk_grid_attach(GTK_GRID(grid), help_btn, 0, 13, 3, 1);
    gtk_grid_attach(GTK_GRID(grid), clear_btn, 0, 14, 3, 1);

    register_button(login_btn);
    register_button(register_btn);
    register_button(upload_btn);
    register_button(status_btn);
    register_button(result_btn);
    register_button(download_btn);

    g_signal_connect(login_btn, "clicked", G_CALLBACK(on_login_clicked), NULL);
    g_signal_connect(register_btn, "clicked", G_CALLBACK(on_register_clicked), NULL);
    g_signal_connect(upload_btn, "clicked", G_CALLBACK(on_upload_clicked), NULL);
    g_signal_connect(status_btn, "clicked", G_CALLBACK(on_status_clicked), NULL);
    g_signal_connect(result_btn, "clicked", G_CALLBACK(on_result_clicked), NULL);
    g_signal_connect(download_btn, "clicked", G_CALLBACK(on_download_clicked), NULL);
    g_signal_connect(help_btn, "clicked", G_CALLBACK(on_help_clicked), NULL);
    g_signal_connect(clear_btn, "clicked", G_CALLBACK(on_clear_clicked), NULL);

    GtkWidget *right_frame = gtk_frame_new("Raspuns server / output");
    gtk_box_pack_start(GTK_BOX(content), right_frame, TRUE, TRUE, 0);

    GtkWidget *scrolled = gtk_scrolled_window_new(NULL, NULL);
    gtk_container_add(GTK_CONTAINER(right_frame), scrolled);

    GtkWidget *text_view = gtk_text_view_new();
    gtk_text_view_set_editable(GTK_TEXT_VIEW(text_view), FALSE);
    gtk_text_view_set_wrap_mode(GTK_TEXT_VIEW(text_view), GTK_WRAP_WORD_CHAR);
    gtk_container_add(GTK_CONTAINER(scrolled), text_view);
    g_output_buffer = gtk_text_view_get_buffer(GTK_TEXT_VIEW(text_view));

    sock = connect_to_server();
    if (sock < 0) {
        gui_set_status("Eroare conexiune");
        gui_appendf("Nu se poate conecta la server la %s:%d", server_host, server_port);
        gui_append("Porneste serverul cu ./serverds si redeschide clientul.");
    } else {
        gui_set_status("Conectat la server");
        gui_appendf("Conexiune stabilita la %s:%d", server_host, server_port);
        gui_append("Foloseste Register sau Login, apoi Upload/Status/Result/Download.");
    }

    gtk_widget_show_all(window);
}

int main(int argc, char *argv[]) {
    if (argc > 1) {
        strncpy(server_host, argv[1], sizeof(server_host) - 1);
        server_host[sizeof(server_host) - 1] = '\0';
    }

    if (argc > 2) {
        server_port = atoi(argv[2]);
        if (server_port <= 0 || server_port > 65535) {
            fprintf(stderr, "Port invalid. Folositi un port intre 1 si 65535.\n");
            return 1;
        }
    }

    GtkApplication *app = gtk_application_new("ro.pcd.geods.client", G_APPLICATION_DEFAULT_FLAGS);
    g_signal_connect(app, "activate", G_CALLBACK(activate_gui), NULL);

    int status = g_application_run(G_APPLICATION(app), 1, argv);
    g_object_unref(app);

    return status;
}