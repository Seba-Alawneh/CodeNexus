from abc import ABC, abstractmethod
import typing


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.storage = []
        self.rank = 0

    @abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: typing.Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        out = (self.rank, self.storage.pop(0))
        self.rank += 1
        return out


class NumericProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if type(data) in [int, float]:
            return True
        if type(data) is list:
            for n in data:
                if type(n) not in [int, float]:
                    return False
            return True
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise Exception("Improper numeric data")
        if type(data) is list:
            for n in data:
                self.storage.append(str(n))
        else:
            self.storage.append(str(data))


class TextProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if type(data) is str:
            return True
        if type(data) is list:
            for n in data:
                if type(n) is not str:
                    return False
            return True
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise Exception("Improper string data")
        if type(data) is list:
            for n in data:
                self.storage.append(n)
        else:
            self.storage.append(data)


class LogProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if type(data) is dict:
            for k, v in data.items():
                if type(k) is not str or type(v) is not str:
                    return False
            return True
        if type(data) is list:
            for n in data:
                if type(n) is not dict:
                    return False
                for k, v in n.items():
                    if type(k) is not str or type(v) is not str:
                        return False
            return True
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise Exception("Improper log data")
        if type(data) is list:
            for n in data:
                self.storage.append(str(n))
        else:
            self.storage.append(str(data))


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    num1 = NumericProcessor()
    print(f"Trying to validate input '42':  {num1.validate(42)}")
    print(f"Trying to validate input 'Hello':  {num1.validate('Hello')}")

    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num1.ingest("foo")
    except Exception as e:
        print(f"Got exception:  {e}")
    print("Processing data:  [1, 2, 3, 4, 5]")
    print("Extracting 3 values...")
    num1.ingest([1, 2, 3, 4, 5])
    for i in range(3):
        temp = num1.output()
        print(f"Numeric value {temp[0]}:  {temp[1]}")

    print("\nTesting Text Processor...")
    txt = TextProcessor()
    print(f"Trying to validate input '42':  {txt.validate(42)}")
    print("Processing data:  ['Hello', 'Nexus', 'World']")
    txt.ingest(["Hello", "Nexus", "World"])
    print("Extracting 1 value...")
    t = txt.output()
    print(f"Text value {t[0]}:  {t[1]}")

    print("\nTesting Log Processor...")
    log1 = LogProcessor()
    print(f"Trying to validate input 'Hello':  {log1.validate('Hello')}")
    log_data = [
        {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
        {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}
    ]
    print(f"Processing data:  {log_data}")
    log1.ingest(log_data)
    print("Extracting 2 values...")
    for _ in range(2):
        out = log1.output()
        d = eval(out[1])
        print(f"Log entry {out[0]}:  {d['log_level']}: {d['log_message']}")
