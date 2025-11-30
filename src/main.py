from Pyro4 import expose


class Solver:
    def __init__(self, workers=None, input_file_name=None, output_file_name=None):
        self.input_file_name = input_file_name
        self.output_file_name = output_file_name
        self.workers = workers

        print("Inited")

    def solve(self):
        print("Job Started")
        print("Workers %d" % len(self.workers))

        (key, file_content) = self.read_input()
        num_workers = len(self.workers)
        content_length = len(file_content)

        chunk_size = content_length // num_workers

        mapped = []
        for i in range(num_workers):
            start = i * chunk_size
            end = (i + 1) * chunk_size if i < num_workers - 1 else content_length

            chunk = file_content[start:end]
            mapped.append(self.workers[i].mymap(chunk, key))

        encrypted = self.myreduce(mapped)

        self.write_output(encrypted)

        print("Job Finished")

    @staticmethod
    @expose
    def mymap(chunk, key):
        offset = len(chunk) % len(key)
        result = ""

        for i in range(len(chunk)):
            result += chr(ord(chunk[i]) ^ ord(key[(offset + i) % len(key)]))

        return result

    @staticmethod
    @expose
    def myreduce(mapped):
        print("reduce")
        output = ""

        for chunk in mapped:
            print("reduce loop")
            output = output + chunk.value
        print("reduce done")
        return output

    def read_input(self):
        f = open(self.input_file_name, "r")

        key = f.readline()
        contents = f.read()
        f.close()

        return key, contents

    def write_output(self, output):
        f = open(self.output_file_name, "w")
        f.write(output)
        f.close()

        print("output done")
