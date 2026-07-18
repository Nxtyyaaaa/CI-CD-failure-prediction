import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt

df = pd.read_csv("output/features.csv")

print("Shape:", df.shape)
print("\nColumns:")
print(df.columns)

print("\nClass Distribution:")
print(df["status_label"].value_counts())

numeric = df.select_dtypes(include="number")

corr = numeric.corr()

print("\nCorrelation with Target:")
print(corr["status_label"].sort_values(ascending=False))

plt.figure(figsize=(10,8))
sns.heatmap(corr, cmap="coolwarm", annot=False)
plt.title("Feature Correlation")
plt.show()