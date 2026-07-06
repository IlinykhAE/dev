import random


class MarsURLEncoder:

    def __init__(self):
        self.code_link = {'https://ma.rs/7aaABCB': 'https://tsup.ru/mars/marsohod-1/01-09-2023/daily_job.html'}

    def encode(self, long_url):
        """Кодирует длинную ссылку в короткую вида https://ma.rs/X7NYIol."""
        char_list = 'abcdefABCDEF1234567890'
        hash_link = ''
        keys = list(self.code_link.keys())
        for i in range(7):
            hash_link += random.choice(char_list)
        while hash_link in keys:
            for i in range(7):
                hash_link += random.choice(char_list)
        self.code_link[f'https://ma.rs/{hash_link}'] = long_url
        return f'https://ma.rs/{hash_link}'

    def decode(self, short_url):
        """Декодирует короткую ссылку вида https://ma.rs/X7NYIol в исходную."""
        # # hash_link = short_url.split('/')
        # return self.code_link[hash_link[-1]]
        return self.code_link[short_url]


test1 = MarsURLEncoder()
# test1.encode('https://tsup.ru/mars/marsohod-1/01-09-2023/daily_job.html')
# test1.encode('https://mars-program.ru/all/010923/plan_B.htm')
print(test1.decode('https://ma.rs/7aaABCB'))
# print(test1.code_link)
