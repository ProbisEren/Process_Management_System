#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <sys/wait.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <sys/msg.h>
#include <time.h>

#define MAX_PROC 50 // aynı anda açılcak max process sayısı
#define SHM_KEY 0x1234 // shared memory key 
#define SEM_KEY 0x5678 // semaphore key
#define MSG_KEY 0x9999 // message queue keyi

typedef enum{ // attacehd detached belirlemek için enum
    ATTACHED = 0,
    DETACHED = 1
} ProcessMode;


void show_menu(){ // menü
    printf("--------------------------------------\n");
    printf("  ProcX v1.0                          \n");
    printf("--------------------------------------\n");
    printf("  1. Run a new program                \n");
    printf("  2. List running programs            \n");
    printf("  3. Terminate a program              \n");
    printf("  0. Exit                             \n");
    printf("--------------------------------------\n");
    printf("Your choice: ");
}

// hoca verdi başlangıç ds
typedef struct
{
    pid_t pid;
    pid_t owner;
    char cmd[256];
    ProcessMode mode;
    time_t start;
    int active;
    int finished; 
} ProcessInfo;

typedef struct
{
    ProcessInfo list[MAX_PROC];
    int count;
} SharedData;

typedef struct
{
    long type;
    int action; 
    pid_t pid;
    pid_t sender;
} Message;
// hoca verdi bitiş ds


// global değişkenler çoğu classta var
int shmid, semid, msqid;
SharedData *data;
int running = 1;




void sem_lock(){ // semaphoreu başka processler girmesin d iye kitliyo / sayarken falan atlama olmasın diye
    semop(semid, &(struct sembuf){0, -1, 0}, 1);
}


void sem_unlock(){// semaphore kilidini açar processler girebilir
    semop(semid, &(struct sembuf){0, 1, 0}, 1);
}



void send_msg(int action, pid_t pid){ // start veya terminate mesajları yollar ipc için
    Message m = {1, action, pid, getpid()};
    msgsnd(msqid, &m, sizeof(m) - sizeof(long), 0); // bu ne
}


void *ipc_listener(void *arg){ // gelen mesajı dinler ve yazdırır
    Message m;
    while (running){

        if (msgrcv(msqid, &m, sizeof(m) - sizeof(long), 0, 0) > 0){ // msqid idli mesajdan gelen mesaj başarıyla alındıysa
            
            
                if (m.action == 1)
                    printf("[IPC] New process started: PID %d\n", m.pid); // yazdır
                
            
        }
        usleep(200000);
    }
    return NULL;
}


void *monitor(void *arg){
    int status;

    while (running){

        sem_lock();

        for (int i = 0; i < data->count; i++){ //, allthe processes

            if (data->list[i].active && !data->list[i].finished && waitpid(data->list[i].pid, &status, WNOHANG) > 0){ // hepsi true ise gerçekten birmiştir

                printf("[MONITOR] Process %d was terminated\n",data->list[i].pid); // idli process terminated

                data->list[i].finished = 1; // işareti değiştiriyoruz ki mesaj tekrar yazılmasın
                send_msg(2, data->list[i].pid);// 2 terminatedi yani terminate edildi mesajı gönderiyoruz her yere
            }
        }
        sem_unlock();
        sleep(2);
    }
    return NULL;
}


void list_proc(){// list all the processes 
    sem_lock();
    printf("\nPID\tCMD\t\tMODE\tOWNER\tTIME\n");

    for (int i = 0; i < data->count; i++){
        if (data->list[i].active && !data->list[i].finished){

            printf("%d\t%s\t%s\t%d\t%lds\n",
                   data->list[i].pid,
                   data->list[i].cmd,
                   data->list[i].mode ? "DET" : "ATT",
                   data->list[i].owner,
                   time(NULL) - data->list[i].start);
        }
    }
    sem_unlock();
}


void start_proc(){ // process oluştur

    char cmd[256]; // komut
    int mode;   // att mi det mi 0 1

    printf("Enter command: ");
    while (getchar() != '\n'); // menüden gelen \nleri temizle yoksa yazdığını anlamıyo
    fgets(cmd, 256, stdin);
    cmd[strcspn(cmd, "\n")] = 0;// satır atlayana kadar

    printf("Mode (0:Attached,1:Detached): ");
    scanf("%d", &mode);
    while (getchar() != '\n'); // nolur nolmaz

    pid_t pid = fork(); // parenttan child
    if (pid == 0){// childsa

        if (mode == DETACHED)
            setsid(); // terminalde kopar

        char *args[] = {"sh", "-c", cmd, NULL};
        execvp(args[0], args);
        exit(1);
    }

    sem_lock();
    ProcessInfo *p = &data->list[data->count++];// boş yer bul ve her şeyi kaydet
    p->pid = pid;
    p->owner = getpid();
    strcpy(p->cmd, cmd);
    p->mode = mode; 
    p->start = time(NULL);
    p->active = 1;
    p->finished = 0;
    sem_unlock();

    send_msg(1, pid); // mesaj gönder oluşturuldu

    printf("[SUCCESS] Process started: PID %d\n", pid);
}



void terminate_proc(){

    pid_t pid;
    printf("PID to terminate: ");
    scanf("%d", &pid);

    sem_lock();

    for (int i = 0; i < data->count; i++){// all the processess

        if (data->list[i].pid == pid && data->list[i].active && !data->list[i].finished){// doğru id - yaşıyo - not killed

            
            if (data->list[i].mode == DETACHED) //  kendi process grubu olduğu için tüm grubu öldür
                kill(-pid, SIGTERM); 
            else
                kill(pid, SIGTERM);// sadece kendini
            

            data->list[i].finished = 1; // bitti olarak işaretle
            printf("[INFO] Signal SIGTERM sent to Process %d\n", pid);
            sleep(2);// slaytta istio
            printf("[MONITOR] Process %d was terminated\n", pid);
            break;
        }
    }
    sem_unlock();
}

void cleanup_attached_processes(){ // exit diyince attached olan processler ölsün diye
    sem_lock();
    for (int i = 0; i < data->count; i++){ // tüm processler

        if (data->list[i].active && !data->list[i].finished && data->list[i].mode == ATTACHED && data->list[i].owner == getpid()){ // önemli !! listede-ölmemiş-attached ve KURUCUSU BU TERMİNALSE

            kill(data->list[i].pid, SIGTERM);

            sleep(1); // beklemekte fayda var :)

            // hala yaşıyosa
            if (kill(data->list[i].pid, 0) == 0){

                kill(data->list[i].pid, SIGKILL);
            }

            data->list[i].active = 0;
            data->list[i].finished = 1;
        }
    }
    sem_unlock();
}


int main()
{
    int first_instance = 0;// bu önemli çünkü buna dikkat etmezsek hamer shared memoryde hem de ipcde sorun oluyo

    
    shmid = shmget(SHM_KEY, sizeof(SharedData),0666 | IPC_CREAT | IPC_EXCL); // yoksa oluştur varsa hata ver

    if (shmid >= 0){ // ilk terminal her şeyi sıfırdan oluşturur
        first_instance = 1;
        data = (SharedData *)shmat(shmid, NULL, 0);
        memset(data, 0, sizeof(SharedData)); 
    }
    else{ // ilk değilse direkt bağlan
        
        shmid = shmget(SHM_KEY, sizeof(SharedData), 0666);
        data = (SharedData *)shmat(shmid, NULL, 0);
    }

    
    semid = semget(SEM_KEY, 1, 0666 | IPC_CREAT); // sadece 1 kere semaphore oluştur

    if (first_instance){
        semctl(semid, 0, SETVAL, 1); // kilit değeri 1 unutma yani açık
    }

    
    msqid = msgget(MSG_KEY, 0666 | IPC_CREAT); // ipc içim message queue

    //msqid = msgget(MSG_KEY, 0666 | IPC_CREAT);

    pthread_t t1, t2;
    pthread_create(&t1, NULL, monitor, NULL); // process bitti mi diye bakar
    pthread_create(&t2, NULL, ipc_listener, NULL); // termineldengelen mesajı dinler

    while (1){ // çıkana kadar dön
        int c;

        show_menu();

        if (scanf("%d", &c) != 1){
            printf("Lütfen sadece sayı girin.\n");
            while (getchar() != '\n'); // önceki \ni alma
            continue;
        }

        if (c == 1)
            start_proc();
        else if (c == 2)
            list_proc();
        else if (c == 3)
            terminate_proc();
        else if (c == 0)
            break;
        else
            printf("Geçersiz seçim\n");
    }

    cleanup_attached_processes(); // en son çıkınca attached olanları silmesi için
    running = 0;
    pthread_join(t1, NULL);
    pthread_join(t2, NULL); 
    shmdt(data); // belleği serbest brakmak için ama sadece kapanan terminal için dipğeri haal kullanabilir
    return 0;
}