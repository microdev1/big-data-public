# Create a file named "nos.txt" and write numbers from 1 to 101 into it, each on a new line.
with open("nos.txt", "w") as file:
    for i in range(1, 102):
        file.write(f"{i}\n")
