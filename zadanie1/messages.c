#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>

#define MAX_MESSAGES 5
#define MAX_MESSAGE_LEN 1024

char *messages[MAX_MESSAGES];
int messages_count = 0;
int running = 1;

pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t cond_producer = PTHREAD_COND_INITIALIZER;
pthread_cond_t cond_consumer = PTHREAD_COND_INITIALIZER;

void *producer(void *arg)
{
  char buffer[MAX_MESSAGE_LEN];

  while (running && fgets(buffer, sizeof(buffer), stdin) != NULL)
  {
    buffer[strcspn(buffer, "\n")] = '\0';

    if (strcmp(buffer, "exit") == 0)
    {
      running = 0;
      pthread_cond_broadcast(&cond_consumer);
      break;
    }

    pthread_mutex_lock(&mutex);

    while (messages_count == MAX_MESSAGES)
    {
      pthread_cond_wait(&cond_producer, &mutex);
    }

    messages[messages_count] = malloc(strlen(buffer) + 1);
    if (messages[messages_count] != NULL)
    {
      strcpy(messages[messages_count], buffer);
      messages_count++;
    }

    pthread_cond_signal(&cond_consumer);
    pthread_mutex_unlock(&mutex);
  }

  running = 0;
  pthread_cond_broadcast(&cond_consumer);
  return NULL;
}

void *consumer(void *arg)
{
  int id = *((int *)arg);

  while (1)
  {
    pthread_mutex_lock(&mutex);

    while (messages_count == 0 && running)
    {
      pthread_cond_wait(&cond_consumer, &mutex);
    }

    if (!running && messages_count == 0)
    {
      pthread_mutex_unlock(&mutex);
      break;
    }

    if (messages_count > 0)
    {
      char *message = messages[0];

      for (int i = 0; i < messages_count - 1; i++)
      {
        messages[i] = messages[i + 1];
      }
      messages_count--;
      messages[messages_count] = NULL;

      printf("ПОЛУЧЕНО СООБЩЕНИЕ В %d: %s\n", id, message);

      free(message);

      pthread_cond_signal(&cond_producer);
    }

    pthread_mutex_unlock(&mutex);
    sleep(1);
  }

  return NULL;
}

int main()
{
  pthread_t producer_thread, consumer_thread1, consumer_thread2, consumer_thread3;
  int ids[] = {1, 2, 3};

  for (int i = 0; i < MAX_MESSAGES; i++)
  {
    messages[i] = NULL;
  }

  printf("Расслыка сообщений\n");
  printf("Введите сообщения (для выхода введите 'exit'):\n");

  pthread_create(&producer_thread, NULL, producer, NULL);
  pthread_create(&consumer_thread1, NULL, consumer, &ids[0]);
  pthread_create(&consumer_thread2, NULL, consumer, &ids[1]);
  pthread_create(&consumer_thread3, NULL, consumer, &ids[2]);

  pthread_join(producer_thread, NULL);
  pthread_join(consumer_thread1, NULL);
  pthread_join(consumer_thread2, NULL);
  pthread_join(consumer_thread3, NULL);

  pthread_mutex_lock(&mutex);
  for (int i = 0; i < messages_count; i++)
  {
    if (messages[i] != NULL)
    {
      free(messages[i]);
      messages[i] = NULL;
    }
  }
  pthread_mutex_unlock(&mutex);

  printf("Работа завершена\n");

  pthread_mutex_destroy(&mutex);
  pthread_cond_destroy(&cond_producer);
  pthread_cond_destroy(&cond_consumer);

  return 0;
}