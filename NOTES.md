Team: Aleksandr Shashkov, Kira Viryassova

1. 1) Pull the Docker image:

   bash docker pull ghcr.io/aleksanchos08/cdc-lab2:6f15de3d8e1fd1374bde03f9e851feaf98270b31


   2) Then run the container:

   bash docker run --rm -p 8000:8000 ghcr.io/aleksanchos08/cdc-lab2:6f15de3d8e1fd1374bde03f9e851feaf98270b31

2. I used vector clocks to track causal relationships between messages.
   This allows nodes to detect whether one event happened before another or whether two events are concurrent.
   This is more informative than using only physical timestamps.

3. During Part 1, some automated tests failed because the POST /say endpoint returned HTTP 404.
   I investigated the problem and found that the required endpoint was missing from node.py.
   I implemented the missing endpoint and message-handling logic. After fixing it, all tests passed.

   Commit: https://github.com/Aleksanchos08/cdc-lab2/commit/6ddf6c26e4aa0b9c02521936bc2ac0c49272e34e
