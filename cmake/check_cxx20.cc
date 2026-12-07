#include <atomic>
#include <map>
#include <string>

int main() {
    int value = 0;
    std::atomic_ref<int> a(value);
    std::map<int, int> m;
    std::string s = "test";
    return a.load() + m.contains(1) + s.starts_with("t");
}
