'''if __name__ == "__main__":
    a = [15, 11, 27, 8, 12]
    h = HashTable(BUCKET_SIZE
    for x in a:
        h.insert(x)
    h.pop(x)
    h.dump()'''

# Going to Implemenmt hahs table i hope u like it 

BUCKET_SIZE = 7
class HashTable(object):
    def __init__(self , bucket):
        self._bucket = bucket
        self._table = [[] for _ in range(bucket)]
    
    def hashfunc(self , key):
        return (key % self._bucket)
    
    def insert(self , key):
        idx = self.hashfunc(key)
        self._table[idx].append(key)

    def pop(self , key):
        idx = self.hashfunc(key)
        if key not in self._table[idx]:
            return "Fck uu"
        
        self._table[idx].remove(key)

    def dump(self):
        for i , bucket in enumerate(self._table):
            print(f"{[i]}" , *bucket , sep = " == ")

if __name__ == "__main__":
    a = [15, 11, 27, 8, 12]
    h = HashTable(BUCKET_SIZE)
    for x in a:
        h.insert(x)
    h.pop(a[-1])
    h.dump()

#Tahnks Love u
