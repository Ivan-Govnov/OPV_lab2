#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <chrono>
#include <vector>
#include <string>

//общая очередь задач
std::queue<int> tasks;
std::mutex queue_mutex;
std::condition_variable cv;
bool finished = false;

//сбора статистики по потокам
std::vector<std::pair<std::thread::id, int>> stats;
std::mutex stats_mutex;


thread_local int tasks_processed = 0; //счётчик обработанных задач для каждого потребителя


std::recursive_mutex rec_mtx;
std::mutex plain_mtx; // для демонстрации deadlock

void log_recursive_helper(const std::string& msg) {
    std::lock_guard<std::recursive_mutex> lock(rec_mtx);
    std::cout << " [rec] " << msg << " from thread " << std::this_thread::get_id() << std::endl;
}

void log_recursive(const std::string& msg) {
    std::lock_guard<std::recursive_mutex> lock(rec_mtx);
    std::cout << " [rec] " << msg << " from thread " << std::this_thread::get_id() << std::endl;
    log_recursive_helper("calling helper"); // рекурсивный вызов работает благодаря recursive_mutex
}

// функции с обычным mutex (deadlock при рекурсивном вызове)
void log_deadlock_helper(const std::string& msg) {
    std::lock_guard<std::mutex> lock(plain_mtx);
    std::cout << " [plain] " << msg << " from thread " << std::this_thread::get_id() << std::endl;
}

void log_deadlock(const std::string& msg) {
    std::lock_guard<std::mutex> lock(plain_mtx);
    std::cout << " [plain] " << msg << " from thread " << std::this_thread::get_id() << std::endl;

    log_deadlock_helper("calling helper");
}

// производитель
void producer() {
    for (int i = 1; i <= 20; ++i) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex); // кратковременная блокировка
            tasks.push(i);
            std::cout << "Производитель добавил: " << i << std::endl;
        }
        cv.notify_one(); // будим один ожидающий поток
        std::this_thread::sleep_for(std::chrono::milliseconds(50)); // имитация затрат времени
    }
    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        finished = true;
    }
    cv.notify_all(); // будим все потоки (производство завершено)
}

// потребитель
void consumer(int id) {
    while (true) {
        std::unique_lock<std::mutex> lock(queue_mutex); // unique_lock для работы с condition_variable
        // ждём, пока очередь не пуста или не завершено производство
        cv.wait(lock, [] { return !tasks.empty() || finished; });

        if (!tasks.empty()) {
            int task = tasks.front();
            tasks.pop();

            // явно освобождаем мьютекс очереди перед обработкой задачи
            lock.unlock(); // демонстрация возможности unique_lock

            // увеличиваем счётчик
            ++tasks_processed;

            // имитация обработки
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            int result = task * task; //квадрат числа

            //лгируем с использованием recursive_mutex
            log_recursive("Обработана задача " + std::to_string(task) + " -> " + std::to_string(result));
        }
        else if (finished) {
            // очередь пуста и производитель закончил (выходим)
            break;
        }
    }

    //сохраняем статистику по потоку
    {
        std::lock_guard<std::mutex> lock(stats_mutex);
        stats.emplace_back(std::this_thread::get_id(), tasks_processed);
    }
}

int main() {
    setlocale(LC_ALL, "ru_RU.UTF-8");
    // recursive_mutex (без deadlock)

    std::cout << "Демонстрация recursive_mutex" << std::endl;
    std::thread t_rec([] {
        log_recursive("First call");
    });
    t_rec.join();


    // deadlock с обычным mutex
    
    // std::cout << "Демонстрация deadlock с обычным mutex" << std::endl;
    // std::thread t_dead([] {
    //     log_deadlock("First call");
    // });
    // t_dead.join(); //здесь зависнет
    

    std::cout << "\nЗапуск Producer-Consumer" << std::endl;

    // запуск производителя и трёх потребителей
    std::thread prod(producer);
    const int num_consumers = 3;
    std::vector<std::thread> consumers;
    for (int i = 0; i < num_consumers; ++i) {
        consumers.emplace_back(consumer, i + 1);
    }

    prod.join();
    for (auto& c : consumers) {
        c.join();
    }

    // вывод статистики
    std::cout << "\n=== Статистика по потокам ===" << std::endl;
    for (const auto& entry : stats) {
        std::cout << "Поток " << entry.first << " обработал " << entry.second << " задач" << std::endl;
    }

    return 0;
}