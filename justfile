default: run

build:
    cmake -B build -S .
    cmake --build build

run: build
     ./build/skuDB sku.db

serve: build
     ./build/skuDB server.db --server 5433

test: build
      cd build && ctest --output-on-failure

clean:
    rm -rf build/
