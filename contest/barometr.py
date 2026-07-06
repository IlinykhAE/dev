def main(n):
    if n <= 1:
        return 1
    else:
        return main(n-1) + main(n-2)


print(main(2))
print(main(3))
print(main(4))
print(main(5))
print(main(6))
