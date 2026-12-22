//my malloc
/*int main(){
  char* a = (char*)my_malloc(100);
  char* b=(char*)my_malloc(100);
  strcpy(a , "hello malloc");
  printf("a=%p b=%p -> %s\n" ,(void*)a ,(void*)b , a);
  my_free(a);
  char* c = (char*)my_malloc(50);
  printf("c=%p  (same address as a: memory reused)\n", (void*)c);
  my_free(b);
  my_free(c);
  char* d = (char*)my_malloc(200); 
  printf("d=%p  (same address as a: coalescing worked)\n", (void*)d);

}*/


#include<cstdio>
#include<cstring>

alignas(16) static unsigned char HEAP[64*1024];
static size_t heap_used = 0;

struct alignas(16) Block{
  size_t size ;
  bool used ;
  Block* next;
};

static Block* first = nullptr ,*last = nullptr;

static size_t align16(size_t n){return (n+15) & ~size_t(15);}

void* my_malloc(size_t n){
  if (n == 0) return nullptr;
  n = align16(n);
  for(Block*b = first;b;b = b->next){
    if(!b->used && b->size >= n){
      if(b->size >= n+ sizeof(Block)+16){
        Block* nb = (Block*)((unsigned char*)b + sizeof(Block)+n);
        nb->size = b->size -n - sizeof(Block);
        nb->used = false;
        nb->next = nb;
        b->size = n;
        b->next = nb;
        if(last == b) last = nb;
      }
      b->used = true;
      return (unsigned char*)b + sizeof(Block);
    }
  }
  
  if(heap_used + sizeof(Block) +n > sizeof(HEAP)) return nullptr;
  Block* b = (Block*)(HEAP + heap_used);
  heap_used += sizeof(Block)+n;
  b->size = n ; b->used = true;b->next = nullptr;
  if(last) last->next = b; else first = b;
  last = b;
  return (unsigned char*)b + sizeof(Block);



}

void my_free(void* p){
  if(!p) return;
  Block* b = (Block*)((unsigned char*)p - sizeof(Block));
  b->used = false;

  for(Block* x = first; x && x->next;){
    unsigned char* end= (unsigned char*)x + sizeof(Block) + x->size;
    if(!x->used && !x->next->used && end == (unsigned char*)x->next){
      if(last == x->next) last =x;
      x->size += sizeof(Block) + x->next->size;
      x->next = x->next->next;
    }else{
      x = x->next;
    }
  }
  
}
int main(){
  char* a = (char*)my_malloc(100);
  char* b=(char*)my_malloc(100);
  strcpy(a , "hello malloc");
  printf("a=%p b=%p -> %s\n" ,(void*)a ,(void*)b , a);
  my_free(a);
  char* c = (char*)my_malloc(50);
  printf("c=%p  (same address as a: memory reused)\n", (void*)c);
  my_free(b);
  my_free(c);
  char* d = (char*)my_malloc(200); 
  printf("d=%p  (same address as a: coalescing worked)\n", (void*)d);

}
