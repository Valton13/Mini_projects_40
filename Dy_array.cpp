
#include<cstdio>

struct Dynamic_array{
  int* arr;
  int size;
  int capacity;
};

void init(Dynamic_array*a , int capacity){
  a->arr = new int[capacity]{};
}

void resize_arr(Dynamic_array* a){
  int new_cap = a->capacity * 2;
  if(new_cap == 0 ) new_cap = 1;

  int* new_arrr = new int[new_cap]{};
  for(int i = 0;i<a->size ; i++)
    new_arrr[i] = a->arr[i];
  delete[] a->arr;
  a->arr = new_arrr;
  a->capacity = new_cap;
}

void push_back(Dynamic_array*a , int value){
  if(a->size == a->capacity) resize_arr(a);
  a->arr[a->size] = value;
  a->size++;
}

int popback(Dynamic_array*a){
  if(a->size == 0){printf("arr emp\n"); return -1;}
  a->size--;
  return a->arr[a->size];
}

int get(Dynamic_array*a,int i){
  if(i<0 || i >= a->size){printf("idx out"); return -1;}
  return a->arr[i];
}

void insert(Dynamic_array*a , int i , int v){
  if(i<0 || i >= a->size){printf("idx out"); return ;}

  a->arr[i] = v;
}

void printArray(Dynamic_array*a){
    printf("size=%d capacity=%d | [", a->size, a->capacity);
    for (int i = 0; i < a->size; ++i)
        printf("%d%s", a->arr[i], (i + 1 < a->size) ? ", " : "");
    printf("]\n");
}

void destroy(Dynamic_array*a){
  delete[] a->arr;
  a->arr = nullptr;
  a->size = 0;
  a->capacity = 0;
}
int main() {
    Dynamic_array a;
    int capacity;

    printf("Enter initial capacity: ");
    if (scanf("%d", &capacity) != 1 || capacity < 0) {
        printf("Invalid capacity.\n");
        return 1;
    }

    init(&a, capacity);
    printf("Memory successfully allocated. size=%d capacity=%d\n", a.size, a.capacity);

    // push more values than the capacity, so resizeArray() has to run
    for (int j = 1; j <= 9; ++j) {
        int before = a.capacity;
        push_back(&a, j);
        if (a.capacity != before)
            printf("resize: capacity %d -> %d (copied %d elements)\n",
                   before, a.capacity, a.size - 1);
    }
    printArray(&a);

    insert(&a, 2, 99);
    printf("after insert(2, 99): ");
    printArray(&a);

    printf("popback returned %d\n", popback(&a));
    printArray(&a);

    destroy(&a);
    return 0;
}
