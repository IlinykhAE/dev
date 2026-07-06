class CipherMaster:
    alphabet = 'абвгдеёжзийклмнопрстуфхцчшщъыьэюя'

    def cipher(self, original_text, shift):
        self.cesar_text = [char for char in original_text.lower()]
        for num_char in range(0, len(self.cesar_text)):
            if self.cesar_text[num_char] in self.alphabet:
                if self.alphabet.index(
                    self.cesar_text[num_char]) + shift <= len(
                        self.alphabet) - 1:
                    self.cesar_text[num_char] = self.alphabet[
                        self.alphabet.index(self.cesar_text[num_char]) + shift]
                else:
                    self.cesar_text[num_char] = self.alphabet[(
                        self.alphabet.index(
                            self.cesar_text[num_char]) + shift) - len(
                                self.alphabet)]
            else:
                continue
        return ''.join(self.cesar_text)

    def decipher(self, cipher_text, shift):
        self.cesar_text = [char for char in cipher_text.lower()]
        for num_char in range(0, len(self.cesar_text)):
            if self.cesar_text[num_char] in self.alphabet:
                if self.alphabet.index(self.cesar_text[
                        num_char]) - shift <= len(self.alphabet) - 1:
                    self.cesar_text[num_char] = self.alphabet[
                        self.alphabet.index(self.cesar_text[num_char]) - shift]
                else:
                    self.cesar_text[num_char] = self.alphabet[(
                        self.alphabet.index(
                            self.cesar_text[num_char]) - shift) - len(
                                self.alphabet)]
            else:
                continue
        return ''.join(self.cesar_text)

    def process_text(self, text, shift, is_encrypt):
        ciphered_str = [char for char in text.lower()]
        if is_encrypt:
            shift = shift
        else:
            shift *= -1
        for num_char in range(0, len(ciphered_str)):
            if ciphered_str[num_char] in self.alphabet:
                if self.alphabet.index(
                    ciphered_str[num_char]) + shift <= len(
                        self.alphabet) - 1:
                    ciphered_str[num_char] = self.alphabet[
                        self.alphabet.index(ciphered_str[num_char]) + shift]
                else:
                    ciphered_str[num_char] = self.alphabet[(
                        self.alphabet.index(
                            ciphered_str[num_char]) + shift) - len(
                                self.alphabet)]
            else:
                continue
        return ''.join(ciphered_str)


cipher_master = CipherMaster()
print(
    cipher_master.cipher(
        (
            'Однажды ревьюер принял проект с первого раза, '
            'с тех пор я его боюсь'
        ),
        2
    )
)
print(
    cipher_master.decipher(
        'Олебэи яфвнэ мроплж сэжи — э пэй рдв злййвкпш лп нвящывнэ',
        -3
    )
)
print(cipher_master.process_text(
    text='Однажды ревьюер принял проект с первого раза, с тех пор я его боюсь',
    shift=2,
    is_encrypt=True
))
print(cipher_master.process_text(
    text='Олебэи яфвнэ мроплж сэжи — э пэй рдв злййвкпш лп нвящывнэ',
    shift=-3,
    is_encrypt=False
)) 