## Problem Statement

Convert the Spark MLlib code shown at https://docs.databricks.com/_extras/notebooks/source/decision-trees.html to use the CrossValidator autotuner. Note that the given code is in scala, but we expect the solution in PySpark. Report on the best performing model parameters.

## Approach

### Steps

1. **Data Loading**: Load MNIST handwritten digit recognition datasets (train and test) from Google Cloud Storage in CSV format.
2. **Data Preprocessing**: Use `VectorAssembler` to combine pixel columns into a single feature vector and `StringIndexer` to convert string labels to numerical indices.
3. **Pipeline Creation**: Build a ML Pipeline connecting preprocessing stages with the DecisionTreeClassifier.
4. **Hyperparameter Tuning**: Implement CrossValidator with a parameter grid to automatically find the best model parameters.
5. **Model Training**: Train the decision tree with 3-fold cross-validation across multiple parameter combinations.
6. **Evaluation**: Evaluate the best model on both training and test datasets to check for overfitting.
7. **Results Analysis**: Report the optimal hyperparameters and model performance metrics.

### Notes

- The implementation uses PySpark's MLlib distributed machine learning library
- CrossValidator performs automated hyperparameter tuning with k-fold cross-validation
- The solution handles the full MNIST dataset with 784 features (28x28 pixel images)

## Configuration

The implementation uses the following key parameters:

| Parameter | Values Tested | Description |
|-----------|---------------|-------------|
| `maxDepth` | [3, 5, 7, 10] | Maximum depth of the decision tree |
| `maxBins` | [16, 32, 64] | Maximum number of bins for discretizing continuous features |
| `minInstancesPerNode` | [1, 5, 10] | Minimum number of instances each child must have after split |
| `numFolds` | 3 | Number of folds for cross-validation |

## Files

- `decision-trees.ipynb`: Jupyter notebook containing the complete PySpark implementation
- Data was obtained from [kaggle](https://www.kaggle.com/datasets/oddrationale/mnist-in-csv) and has been placed in GCS bucket.

## Architecture

```
[MNIST CSV Data] → [Spark Session] → [VectorAssembler] → [StringIndexer] → [DecisionTreeClassifier] → [CrossValidator] → [Best Model] → [Evaluation Results]
```

## Implementation Details

### 1. Data Pipeline
The notebook creates a robust data processing pipeline:
- **VectorAssembler**: Combines all pixel columns (pixel0-pixel783) into a single feature vector
- **StringIndexer**: Converts categorical labels (0-9) to numerical indices for the classifier

### 2. Cross-Validation Setup
The CrossValidator is configured with:
- **Parameter Grid**: Tests 48 different parameter combinations (4×3×3)
- **Evaluation Metric**: Accuracy for multiclass classification
- **Cross-Validation**: 3-fold validation to ensure robust model selection

### 3. Model Training and Selection
The system:
- Trains multiple decision tree models with different hyperparameter combinations
- Uses cross-validation to select the best performing model
- Prevents overfitting through systematic parameter tuning

### 4. Performance Evaluation
The notebook evaluates:
- **Training Accuracy**: Performance on the training dataset
- **Test Accuracy**: Performance on unseen test data
- **Overfitting Detection**: Compares training vs test accuracy to identify overfitting

## Key Features

- **Distributed Processing**: Leverages Spark's distributed computing for handling large datasets
- **Automated Tuning**: CrossValidator eliminates manual hyperparameter selection
- **Comprehensive Evaluation**: Multiple metrics and overfitting detection
- **Production Ready**: Uses ML Pipelines for reproducible and scalable machine learning workflows

## Expected Results

The CrossValidator will automatically identify the optimal combination of:
- Tree depth that balances model complexity and generalization
- Number of bins that best discretizes the continuous pixel features
- Minimum instances per node that prevents overfitting while maintaining accuracy

The final model performance and best hyperparameters are reported in the notebook output, providing insights into the most effective configuration for MNIST digit classification using decision trees.
